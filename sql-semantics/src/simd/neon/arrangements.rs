//! Instructions that move lanes to other places.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::instructions::LaneNumber;

promise_turns! {
    uint8x16_t as u8x16[16], 16 in a part: vzip1q_u8, vzip2q_u8;
    uint16x8_t as u16x8[8], 8 in a part: vzip1q_u16, vzip2q_u16;
    uint32x4_t as u32x4[4], 4 in a part: vzip1q_u32, vzip2q_u32;
    uint64x2_t as u64x2[2], 2 in a part: vzip1q_u64, vzip2q_u64;
}

macro_rules! promise_every_second_lane {
    ($(
        $type:ident as $view:ident[$count:literal = 2 * $half:literal]:
            $even:ident, $odd:ident, $even_in_place:ident, $odd_in_place:ident;
    )+) => {
        promise_lanes! { $(
            /// The lanes of `left` with an even number, and then those of `right`.
            fn $even(left: $type, right: $type) -> $type: $view[i < $count] = {
                if i < $half { $view(left)[2 * i] } else { $view(right)[2 * i - $count] }
            }
            /// The lanes of `left` with an odd number, and then those of `right`.
            fn $odd(left: $type, right: $type) -> $type: $view[i < $count] = {
                if i < $half { $view(left)[2 * i + 1] } else { $view(right)[2 * i + 1 - $count] }
            }
            /// The lanes with an even number, one of `left` and one of `right` in turns.
            fn $even_in_place(left: $type, right: $type) -> $type: $view[i < $count] = {
                if i % 2 == 0 { $view(left)[i] } else { $view(right)[i - 1] }
            }
            /// The lanes with an odd number, one of `left` and one of `right` in turns.
            fn $odd_in_place(left: $type, right: $type) -> $type: $view[i < $count] = {
                if i % 2 == 0 { $view(left)[i + 1] } else { $view(right)[i] }
            }
        )+ }
    };
}

promise_every_second_lane! {
    uint8x16_t as u8x16[16 = 2 * 8]: vuzp1q_u8, vuzp2q_u8, vtrn1q_u8, vtrn2q_u8;
    uint16x8_t as u16x8[8 = 2 * 4]: vuzp1q_u16, vuzp2q_u16, vtrn1q_u16, vtrn2q_u16;
    uint32x4_t as u32x4[4 = 2 * 2]: vuzp1q_u32, vuzp2q_u32, vtrn1q_u32, vtrn2q_u32;
}

macro_rules! promise_lanes_from_a_number {
    ($($type:ident as $view:ident[$count:literal]: $following:ident, $repeated:ident, like [$($tested:literal),+];)+) => {
        promise_constants! { $(
            /// The lanes from number `FIRST` on, where those of `right` come after those of `left`.
            fn $following(left: $type, right: $type) -> $type: $view[i < $count] = {
                if i + (FIRST as LaneNumber) < $count {
                    $view(left)[i + (FIRST as LaneNumber)]
                } else {
                    $view(right)[i + (FIRST as LaneNumber) - $count]
                }
            } for FIRST: i32 in 0..$count, like [$($tested),+]
        )+ }

        promise_constants! { $(
            /// The lane with number `LANE`, in each lane.
            fn $repeated(value: $type) -> $type: $view[i < $count] = {
                $view(value)[LANE as LaneNumber]
            } for LANE: i32 in 0..$count, like [$($tested),+]
        )+ }
    };
}

promise_lanes_from_a_number! {
    uint8x16_t as u8x16[16]: vextq_u8, vdupq_laneq_u8, like [0, 5, 15];
    uint16x8_t as u16x8[8]: vextq_u16, vdupq_laneq_u16, like [0, 3, 7];
    uint32x4_t as u32x4[4]: vextq_u32, vdupq_laneq_u32, like [0, 1, 2, 3];
    uint64x2_t as u64x2[2]: vextq_u64, vdupq_laneq_u64, like [0, 1];
}

promise_lanes! {
    /// The bytes of `bytes` at the positions in `positions`, and 0 where there is no such position.
    fn vqtbl1q_u8(bytes: uint8x16_t, positions: uint8x16_t) -> uint8x16_t: u8x16[i < 16] = {
        let position = u8x16(positions)[i] as LaneNumber;
        if position < 16 { u8x16(bytes)[position] } else { 0 }
    }
    /// The same with 32 bytes. Those of `second` come after those of `first`.
    fn vqtbl2q_u8(
        first: uint8x16_t,
        second: uint8x16_t,
        positions: uint8x16_t,
    ) -> uint8x16_t: u8x16[i < 16] = {
        let position = u8x16(positions)[i] as LaneNumber;
        if position < 16 {
            u8x16(first)[position]
        } else if position < 32 {
            u8x16(second)[position - 16]
        } else {
            0
        }
    } by {
        arch::vqtbl2q_u8(arch::uint8x16x2_t(first, second), positions)
    }
    /// The same with 64 bytes. Those of each register come after those of the one before.
    fn vqtbl4q_u8(
        first: uint8x16_t,
        second: uint8x16_t,
        third: uint8x16_t,
        fourth: uint8x16_t,
        positions: uint8x16_t,
    ) -> uint8x16_t: u8x16[i < 16] = {
        let position = u8x16(positions)[i] as LaneNumber;
        if position < 16 {
            u8x16(first)[position]
        } else if position < 32 {
            u8x16(second)[position - 16]
        } else if position < 48 {
            u8x16(third)[position - 32]
        } else if position < 64 {
            u8x16(fourth)[position - 48]
        } else {
            0
        }
    } by {
        arch::vqtbl4q_u8(arch::uint8x16x4_t(first, second, third, fourth), positions)
    }
}
