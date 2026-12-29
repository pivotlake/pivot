//! Takes numbers of up to 25 bits out of the bytes they are packed in, four at a time.

use super::bits::number_is_in_four_bytes;
use super::bits::quad_is_moved;
use super::bits::wide_mask_has_the_low_bits;
use sql_semantics::facts::packed_bits::number_at_bit;
use sql_semantics::facts::packed_bits::number_is_bounded;
use sql_semantics::pipeline::bytes::number_of;
use sql_semantics::scan::page_encoding::packed_number;
use sql_semantics::simd::bits::find_u32;
use sql_semantics::simd::neon::i32x4;
use sql_semantics::simd::neon::int32x4_t;
use sql_semantics::simd::neon::u32x4;
use sql_semantics::simd::neon::u8x16;
use sql_semantics::simd::neon::uint32x4_t;
use sql_semantics::simd::neon::uint8x16_t;
use sql_semantics::simd::neon::vandq_u32;
use sql_semantics::simd::neon::vdupq_n_u32;
use sql_semantics::simd::neon::vld1q_s32;
use sql_semantics::simd::neon::vld1q_u8;
use sql_semantics::simd::neon::vqtbl1q_u8;
use sql_semantics::simd::neon::vreinterpretq_u32_u8;
use sql_semantics::simd::neon::vshlq_u32;
use vstd::arithmetic::power2::lemma2_to64;
use vstd::arithmetic::power2::pow2;
use vstd::prelude::*;

verus! {

/// Whether the registers say where number `first_lane + lane` of eight is: `places` has its four
/// bytes, counted from the byte with the first bit of number `first_lane`, and `shifts` has how
/// many bits come before it in the first of them, as a move down.
pub open spec fn is_gather_lane(
    places: uint8x16_t,
    shifts: int32x4_t,
    width: nat,
    first_lane: nat,
    lane: int,
) -> bool {
    let bit = (first_lane + lane) * width;
    let place = bit / 8 - first_lane * width / 8;
    &&& 0 <= place
    &&& place + 3 < 16
    &&& u8x16(places)[4 * lane] == place
    &&& u8x16(places)[4 * lane + 1] == place + 1
    &&& u8x16(places)[4 * lane + 2] == place + 2
    &&& u8x16(places)[4 * lane + 3] == place + 3
    &&& i32x4(shifts)[lane] == -((bit % 8) as int)
}

/// A lane whose bytes and move were calculated from the bit that its number starts at.
pub proof fn lane_is_gathered(
    places: uint8x16_t,
    shifts: int32x4_t,
    width: nat,
    first_lane: nat,
    lane: int,
    bit: int,
    place: int,
)
    requires
        0 <= lane < 4,
        bit == (first_lane + lane) * width,
        place == bit / 8 - first_lane * width / 8,
        0 <= place < 13,
        u8x16(places)[4 * lane] == place,
        u8x16(places)[4 * lane + 1] == place + 1,
        u8x16(places)[4 * lane + 2] == place + 2,
        u8x16(places)[4 * lane + 3] == place + 3,
        i32x4(shifts)[lane] == -(bit % 8),
    ensures
        is_gather_lane(places, shifts, width, first_lane, lane),
{
}

/// Where the numbers of one width are in the bytes of eight of them, and where the eight numbers
/// are that start with the last of them.
pub struct GatherPlan {
    pub width: u32,
    /// How many bytes after the first number the fifth one starts.
    pub second_start: usize,
    pub first_places: uint8x16_t,
    pub second_places: uint8x16_t,
    pub first_shifts: int32x4_t,
    pub second_shifts: int32x4_t,
    /// How many bytes after the first number the eighth one starts.
    pub trailing_first_start: usize,
    /// How many bytes after the first number the twelfth one starts.
    pub trailing_second_start: usize,
    pub trailing_first_places: uint8x16_t,
    pub trailing_second_places: uint8x16_t,
    pub trailing_first_shifts: int32x4_t,
    pub trailing_second_shifts: int32x4_t,
    pub mask: uint32x4_t,
}

impl GatherPlan {
    pub open spec fn is_valid(&self) -> bool {
        &&& self.width <= 25
        &&& self.second_start == 4 * self.width / 8
        &&& forall|lane: int|
            0 <= lane < 4 ==> #[trigger] is_gather_lane(
                self.first_places,
                self.first_shifts,
                self.width as nat,
                0,
                lane,
            )
        &&& forall|lane: int|
            0 <= lane < 4 ==> #[trigger] is_gather_lane(
                self.second_places,
                self.second_shifts,
                self.width as nat,
                4,
                lane,
            )
        &&& self.trailing_first_start == 7 * self.width / 8
        &&& self.trailing_second_start == 11 * self.width / 8
        &&& forall|lane: int|
            0 <= lane < 4 ==> #[trigger] is_gather_lane(
                self.trailing_first_places,
                self.trailing_first_shifts,
                self.width as nat,
                7,
                lane,
            )
        &&& forall|lane: int|
            0 <= lane < 4 ==> #[trigger] is_gather_lane(
                self.trailing_second_places,
                self.trailing_second_shifts,
                self.width as nat,
                11,
                lane,
            )
        &&& forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(self.mask)[lane] == pow2(self.width as nat) - 1
    }

    /// The plan for numbers of `width` bits.
    pub fn new(width: u32) -> (plan: GatherPlan)
        requires
            width <= 25,
        ensures
            plan.is_valid(),
            plan.width == width,
    {
        let (first_places, first_shifts) = GatherPlan::find_places(width, 0);
        let (second_places, second_shifts) = GatherPlan::find_places(width, 4);
        let (trailing_first_places, trailing_first_shifts) = GatherPlan::find_places(width, 7);
        let (trailing_second_places, trailing_second_shifts) = GatherPlan::find_places(width, 11);
        proof {
            wide_mask_has_the_low_bits(width);
        }
        GatherPlan {
            width,
            second_start: 4 * (width as usize) / 8,
            first_places,
            second_places,
            first_shifts,
            second_shifts,
            trailing_first_start: 7 * (width as usize) / 8,
            trailing_second_start: 11 * (width as usize) / 8,
            trailing_first_places,
            trailing_second_places,
            trailing_first_shifts,
            trailing_second_shifts,
            mask: vdupq_n_u32((1u32 << width) - 1),
        }
    }

    /// Where number `first_lane + lane` starts: at which byte, counted from the one where
    /// number `first_lane` starts, and after how many bits of it, as a move down.
    fn find_place(width: u32, first_lane: usize, lane: usize) -> (found: (u8, i32))
        requires
            width <= 25,
            first_lane <= 11,
            lane < 4,
        ensures
            ({
                let bit = (first_lane + lane) * width;
                &&& found.0 == bit / 8 - first_lane * width / 8
                &&& found.0 < 13
                &&& found.1 == -(bit % 8)
            }),
    {
        proof {
            assert((first_lane + lane) * width <= 350 && first_lane * width <= (first_lane + lane) * width
                && (first_lane + lane) * width - first_lane * width <= 75) by (nonlinear_arith)
                requires
                    first_lane <= 11,
                    lane < 4,
                    width <= 25,
            ;
        }
        let bit = (first_lane + lane) * (width as usize);
        let base = first_lane * (width as usize) / 8;
        ((bit / 8 - base) as u8, -((bit % 8) as i32))
    }

    /// Where the four numbers from `first_lane` on are.
    fn find_places(width: u32, first_lane: usize) -> (found: (uint8x16_t, int32x4_t))
        requires
            width <= 25,
            first_lane <= 11,
        ensures
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] is_gather_lane(found.0, found.1, width as nat, first_lane as nat, lane),
    {
        let (first, first_shift) = GatherPlan::find_place(width, first_lane, 0);
        let (second, second_shift) = GatherPlan::find_place(width, first_lane, 1);
        let (third, third_shift) = GatherPlan::find_place(width, first_lane, 2);
        let (fourth, fourth_shift) = GatherPlan::find_place(width, first_lane, 3);
        let place_values: [u8; 16] = [
            first,
            first + 1,
            first + 2,
            first + 3,
            second,
            second + 1,
            second + 2,
            second + 3,
            third,
            third + 1,
            third + 2,
            third + 3,
            fourth,
            fourth + 1,
            fourth + 2,
            fourth + 3,
        ];
        let shift_values: [i32; 4] = [first_shift, second_shift, third_shift, fourth_shift];
        let places = vld1q_u8(place_values.as_slice(), 0);
        let shifts = vld1q_s32(shift_values.as_slice(), 0);
        proof {
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] is_gather_lane(
                places,
                shifts,
                width as nat,
                first_lane as nat,
                lane,
            ) by {
                assert(u8x16(places)[4 * lane] == place_values@[0 + 4 * lane]);
                assert(u8x16(places)[4 * lane + 1] == place_values@[0 + (4 * lane + 1)]);
                assert(u8x16(places)[4 * lane + 2] == place_values@[0 + (4 * lane + 2)]);
                assert(u8x16(places)[4 * lane + 3] == place_values@[0 + (4 * lane + 3)]);
                assert(i32x4(shifts)[lane] == shift_values@[0 + lane]);
                lane_is_gathered(
                    places,
                    shifts,
                    width as nat,
                    first_lane as nat,
                    lane,
                    (first_lane + lane) * width,
                    place_values@[4 * lane] as int,
                );
            }
        }
        (places, shifts)
    }

    /// Four of the numbers that start at the byte `at`: those from `first_lane` on, whose
    /// bytes start `base` bytes later.
    #[inline(always)]
    pub fn gather(
        bytes: &[u8],
        at: usize,
        base: usize,
        places: uint8x16_t,
        shifts: int32x4_t,
        mask: uint32x4_t,
        width: Ghost<nat>,
        first_lane: Ghost<nat>,
        first: Ghost<nat>,
    ) -> (numbers: uint32x4_t)
        requires
            at + base + 16 <= bytes.len(),
            width@ <= 25,
            first@ * width@ == 8 * at,
            base == first_lane@ * width@ / 8,
            forall|lane: int| 0 <= lane < 4 ==> #[trigger] is_gather_lane(places, shifts, width@, first_lane@, lane),
            forall|lane: int| 0 <= lane < 4 ==> #[trigger] u32x4(mask)[lane] == pow2(width@) - 1,
        ensures
            forall|lane: int|
                0 <= lane < 4 ==> #[trigger] u32x4(numbers)[lane] == packed_number(
                    bytes@,
                    width@,
                    first@ + first_lane@ + lane,
                ),
    {
        let loaded = vld1q_u8(bytes, at + base);
        let picked = vqtbl1q_u8(loaded, places);
        let quads = vreinterpretq_u32_u8(picked);
        let moved = vshlq_u32(quads, shifts);
        let numbers = vandq_u32(moved, mask);
        proof {
            assert forall|lane: int| 0 <= lane < 4 implies #[trigger] u32x4(numbers)[lane] == packed_number(
                bytes@,
                width@,
                first@ + first_lane@ + lane,
            ) by {
                assert(is_gather_lane(places, shifts, width@, first_lane@, lane));
                let bit = (first_lane@ + lane) * width@;
                let first_bit = ((first@ + first_lane@ + lane) * width@) as nat;
                assert(first_bit == 8 * at + bit) by (nonlinear_arith)
                    requires
                        first_bit == (first@ + first_lane@ + lane) * width@,
                        bit == (first_lane@ + lane) * width@,
                        first@ * width@ == 8 * at,
                ;
                let place = at + bit / 8;
                let in_load = bit / 8 - base;
                assert(place == first_bit / 8);
                assert(first_bit % 8 == bit % 8);
                assert forall|j: int| 0 <= j < 4 implies #[trigger] u8x16(picked)[4 * lane + j] == bytes@[place + j] by {
                    assert(u8x16(places)[4 * lane + j] == in_load + j);
                    assert(u8x16(loaded)[in_load + j] == bytes@[at + base + (in_load + j)]);
                }
                let quad_bytes = u8x16(picked)@.subrange(4 * lane, 4 * lane + 4);
                assert(quad_bytes =~= bytes@.subrange(place, place + 4)) by {
                    assert forall|j: int| 0 <= j < 4 implies quad_bytes[j] == bytes@.subrange(place, place + 4)[j] by {
                        assert(u8x16(picked)[4 * lane + j] == bytes@[place + j]);
                    }
                }
                number_is_bounded(quad_bytes);
                lemma2_to64();
                assert(8 * quad_bytes.len() == 32);
                let quad = u32x4(quads)[lane];
                assert(quad == find_u32(u8x16(picked), lane));
                assert(quad == number_of(quad_bytes));
                number_is_in_four_bytes(bytes@, width@, first_bit, place as int);
                quad_is_moved(quad, i32x4(shifts)[lane], width@, u32x4(mask)[lane]);
                assert(packed_number(bytes@, width@, first@ + first_lane@ + lane) == number_at_bit(
                    bytes@,
                    first_bit,
                    width@,
                ));
            }
        }
        numbers
    }
}

/// The plans for numbers of every width up to 25 bits.
pub struct GatherPlans {
    pub plans: Vec<GatherPlan>,
}

impl GatherPlans {
    pub open spec fn is_valid(&self) -> bool {
        &&& self.plans@.len() == 26
        &&& forall|width: int|
            0 <= width < 26 ==> (#[trigger] self.plans@[width]).is_valid() && self.plans@[width].width == width
    }

    pub fn new() -> (plans: GatherPlans)
        ensures
            plans.is_valid(),
    {
        let mut plans: Vec<GatherPlan> = Vec::new();
        let mut width: u32 = 0;
        while width < 26
            invariant
                width <= 26,
                plans@.len() == width,
                forall|earlier: int|
                    0 <= earlier < width ==> (#[trigger] plans@[earlier]).is_valid() && plans@[earlier].width == earlier,
            decreases 26 - width,
        {
            plans.push(GatherPlan::new(width));
            width = width + 1;
        }
        GatherPlans { plans }
    }
}

} // verus!
