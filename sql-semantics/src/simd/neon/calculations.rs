//! Instructions that calculate, with the lanes of two registers or with all lanes of one, and
//! those that move bits.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::bits::{take_into_checksum, zeros_before_u8, zeros_before_u16, zeros_before_u32};
#[cfg(any(test, verus_only))]
use crate::simd::float_order::{is_larger_number, is_same_number};
#[cfg(any(test, verus_only))]
use crate::simd::instructions::ExactNumber;
#[cfg(any(test, verus_only))]
use crate::sql::float::{add_floats, divide_floats, multiply_floats, subtract_floats};

promise_sums! {
    int8x16_t as i8x16[16]: vaddq_s8, vsubq_s8;
    int16x8_t as i16x8[8]: vaddq_s16, vsubq_s16;
    int32x4_t as i32x4[4]: vaddq_s32, vsubq_s32;
    int64x2_t as i64x2[2]: vaddq_s64, vsubq_s64;
    uint8x16_t as u8x16[16]: vaddq_u8, vsubq_u8;
    uint16x8_t as u16x8[8]: vaddq_u16, vsubq_u16;
    uint32x4_t as u32x4[4]: vaddq_u32, vsubq_u32;
    uint64x2_t as u64x2[2]: vaddq_u64, vsubq_u64;
}

promise_limited_sums! {
    int8x16_t as i8x16: [i8; 16]: vqaddq_s8, vqsubq_s8;
    int16x8_t as i16x8: [i16; 8]: vqaddq_s16, vqsubq_s16;
    int32x4_t as i32x4: [i32; 4]: vqaddq_s32, vqsubq_s32;
    int64x2_t as i64x2: [i64; 2]: vqaddq_s64, vqsubq_s64;
    uint8x16_t as u8x16: [u8; 16]: vqaddq_u8, vqsubq_u8;
    uint16x8_t as u16x8: [u16; 8]: vqaddq_u16, vqsubq_u16;
    uint32x4_t as u32x4: [u32; 4]: vqaddq_u32, vqsubq_u32;
    uint64x2_t as u64x2: [u64; 2]: vqaddq_u64, vqsubq_u64;
}

promise_products! {
    int8x16_t as i8x16[16]: vmulq_s8;
    int16x8_t as i16x8[8]: vmulq_s16;
    int32x4_t as i32x4[4]: vmulq_s32;
    uint8x16_t as u8x16[16]: vmulq_u8;
    uint16x8_t as u16x8[8]: vmulq_u16;
    uint32x4_t as u32x4[4]: vmulq_u32;
}

promise_extremes! {
    int8x16_t as i8x16[16]: vminq_s8, vmaxq_s8;
    int16x8_t as i16x8[8]: vminq_s16, vmaxq_s16;
    int32x4_t as i32x4[4]: vminq_s32, vmaxq_s32;
    uint8x16_t as u8x16[16]: vminq_u8, vmaxq_u8;
    uint16x8_t as u16x8[8]: vminq_u16, vmaxq_u16;
    uint32x4_t as u32x4[4]: vminq_u32, vmaxq_u32;
}

promise_magnitudes! {
    int8x16_t as i8x16: [i8; 16]: vabsq_s8;
    int16x8_t as i16x8: [i16; 8]: vabsq_s16;
    int32x4_t as i32x4: [i32; 4]: vabsq_s32;
    int64x2_t as i64x2: [i64; 2]: vabsq_s64;
}

promise_float_calculations! {
    float64x2_t as f64x2[2]: vaddq_f64, vsubq_f64, vmulq_f64, vdivq_f64;
}

promise_logic! {
    uint8x16_t as u8x16[16]: vandq_u8, vorrq_u8, veorq_u8;
    uint16x8_t as u16x8[8]: vandq_u16, vorrq_u16, veorq_u16;
    uint32x4_t as u32x4[4]: vandq_u32, vorrq_u32, veorq_u32;
    uint64x2_t as u64x2[2]: vandq_u64, vorrq_u64, veorq_u64;
}

promise_shifts! {
    int8x16_t as i8x16[16]: vshrq_n_s8 >> BITS in i32, like [1, 4, 7] < 8;
    int16x8_t as i16x8[8]: vshrq_n_s16 >> BITS in i32, like [1, 8, 15] < 16;
    int32x4_t as i32x4[4]: vshrq_n_s32 >> BITS in i32, like [1, 16, 31] < 32;
    int64x2_t as i64x2[2]: vshrq_n_s64 >> BITS in i32, like [1, 32, 63] < 64;
    uint8x16_t as u8x16[16]: vshrq_n_u8 >> BITS in i32, like [1, 4, 7] < 8;
    uint16x8_t as u16x8[8]: vshrq_n_u16 >> BITS in i32, like [1, 8, 15] < 16;
    uint32x4_t as u32x4[4]: vshrq_n_u32 >> BITS in i32, like [1, 16, 31] < 32;
    uint64x2_t as u64x2[2]: vshrq_n_u64 >> BITS in i32, like [1, 32, 63] < 64;
    uint8x16_t as u8x16[16]: vshlq_n_u8 << BITS in i32, like [1, 4, 7] < 8;
    uint16x8_t as u16x8[8]: vshlq_n_u16 << BITS in i32, like [1, 8, 15] < 16;
    uint32x4_t as u32x4[4]: vshlq_n_u32 << BITS in i32, like [1, 16, 31] < 32;
    uint64x2_t as u64x2[2]: vshlq_n_u64 << BITS in i32, like [1, 32, 63] < 64;
}

macro_rules! promise_moved_bits {
    ($(
        $type:ident as $view:ident: [$lane:ident; $count:literal]:
            $move_up:ident by $places_type:ident as $places_view:ident, $width:literal;
    )+) => {
        promise_lanes! { $(
            /// Moves the bits of each lane up by its own number of places, or down if the number
            /// is negative. Those that are too many are dropped.
            fn $move_up(value: $type, places: $places_type) -> $type: $view[i < $count] = {
                let places = $places_view(places)[i];
                if places >= 0 {
                    $view(value)[i] << (places as $lane)
                } else {
                    $view(value)[i] >> ((-places) as $lane)
                }
            } if { -$width < $places_view(places)[i] && $places_view(places)[i] < $width }
        )+ }
    };
}

promise_moved_bits! {
    uint8x16_t as u8x16: [u8; 16]: vshlq_u8 by int8x16_t as i8x16, 8;
    uint16x8_t as u16x8: [u16; 8]: vshlq_u16 by int16x8_t as i16x8, 16;
    uint32x4_t as u32x4: [u32; 4]: vshlq_u32 by int32x4_t as i32x4, 32;
    uint64x2_t as u64x2: [u64; 2]: vshlq_u64 by int64x2_t as i64x2, 64;
}

macro_rules! promise_other_signs {
    ($($type:ident as $view:ident: [$lane:ident; $count:literal]: $negate:ident;)+) => {
        promise_lanes! { $(
            /// The number with the other sign. The smallest one stays as it is.
            fn $negate(value: $type) -> $type: $view[i < $count] = {
                if $view(value)[i] == $lane::MIN { $lane::MIN } else { (-$view(value)[i]) as $lane }
            }
        )+ }
    };
}

promise_other_signs! {
    int8x16_t as i8x16: [i8; 16]: vnegq_s8;
    int16x8_t as i16x8: [i16; 8]: vnegq_s16;
    int32x4_t as i32x4: [i32; 4]: vnegq_s32;
    int64x2_t as i64x2: [i64; 2]: vnegq_s64;
}

macro_rules! promise_cleared_bits {
    ($($type:ident as $view:ident[$count:literal]: $clear:ident;)+) => {
        promise_lanes! { $(
            /// The bits of `left` that `right` does not have.
            fn $clear(left: $type, right: $type) -> $type: $view[i < $count] = {
                $view(left)[i] & !$view(right)[i]
            }
        )+ }
    };
}

promise_cleared_bits! {
    uint8x16_t as u8x16[16]: vbicq_u8;
    uint16x8_t as u16x8[8]: vbicq_u16;
    uint32x4_t as u32x4[4]: vbicq_u32;
    uint64x2_t as u64x2[2]: vbicq_u64;
}

/// Instructions whose result has lanes twice as wide.
macro_rules! promise_wide_products {
    ($(
        $type:ident as $view:ident -> $wide:ident as $wide_view:ident:
            [$lane:ident; $count:literal]:
            $low:ident by $multiply:ident and $half:ident, $high:ident, $pairs:ident;
    )+) => {
        promise_lanes! { $(
            /// The products of the first half of the lanes, which always fit.
            fn $low(left: $type, right: $type) -> $wide: $wide_view[i < $count] = {
                ($view(left)[i] as $lane * $view(right)[i] as $lane) as $lane
            } by {
                arch::$multiply(arch::$half(left), arch::$half(right))
            }
            /// The products of the second half of the lanes, which always fit.
            fn $high(left: $type, right: $type) -> $wide: $wide_view[i < $count] = {
                ($view(left)[i + $count] as $lane * $view(right)[i + $count] as $lane) as $lane
            }
            /// The sum of two lanes next to each other, which always fits.
            fn $pairs(value: $type) -> $wide: $wide_view[i < $count] = {
                ($view(value)[2 * i] as $lane + $view(value)[2 * i + 1] as $lane) as $lane
            }
        )+ }
    };
}

promise_wide_products! {
    int8x16_t as i8x16 -> int16x8_t as i16x8: [i16; 8]:
        vmull_low_s8 by vmull_s8 and vget_low_s8, vmull_high_s8, vpaddlq_s8;
    int16x8_t as i16x8 -> int32x4_t as i32x4: [i32; 4]:
        vmull_low_s16 by vmull_s16 and vget_low_s16, vmull_high_s16, vpaddlq_s16;
    int32x4_t as i32x4 -> int64x2_t as i64x2: [i64; 2]:
        vmull_low_s32 by vmull_s32 and vget_low_s32, vmull_high_s32, vpaddlq_s32;
    uint8x16_t as u8x16 -> uint16x8_t as u16x8: [u16; 8]:
        vmull_low_u8 by vmull_u8 and vget_low_u8, vmull_high_u8, vpaddlq_u8;
    uint16x8_t as u16x8 -> uint32x4_t as u32x4: [u32; 4]:
        vmull_low_u16 by vmull_u16 and vget_low_u16, vmull_high_u16, vpaddlq_u16;
    uint32x4_t as u32x4 -> uint64x2_t as u64x2: [u64; 2]:
        vmull_low_u32 by vmull_u32 and vget_low_u32, vmull_high_u32, vpaddlq_u32;
}

macro_rules! promise_counted_bits {
    ($($type:ident as $view:ident[$count:literal]: $count_zeros:ident, $zeros:ident, $distance:ident;)+) => {
        promise_lanes! { $(
            /// How many bits before the first one that is set are not.
            fn $count_zeros(value: $type) -> $type: $view[i < $count] = {
                $zeros($view(value)[i])
            }
            /// How far apart both numbers are.
            fn $distance(left: $type, right: $type) -> $type: $view[i < $count] = {
                $view(left)[i].abs_diff($view(right)[i])
            }
        )+ }
    };
}

promise_counted_bits! {
    uint8x16_t as u8x16[16]: vclzq_u8, zeros_before_u8, vabdq_u8;
    uint16x8_t as u16x8[8]: vclzq_u16, zeros_before_u16, vabdq_u16;
    uint32x4_t as u32x4[4]: vclzq_u32, zeros_before_u32, vabdq_u32;
}

promise_lanes! {
    /// How many bits of each byte are set.
    fn vcntq_u8(value: uint8x16_t) -> uint8x16_t: u8x16[i < 16] = {
        u8x16(value)[i].count_ones() as u8
    }
    /// The smaller one of both, if both are numbers. `-0.0` is smaller than `0.0`.
    fn vminq_f64(left: float64x2_t, right: float64x2_t) -> float64x2_t: f64x2[i < 2] = {
        if is_larger_number(f64x2(right)[i], f64x2(left)[i]) {
            f64x2(left)[i]
        } else if is_larger_number(f64x2(left)[i], f64x2(right)[i]) {
            f64x2(right)[i]
        } else {
            f64::from_bits(f64x2(left)[i].to_bits() | f64x2(right)[i].to_bits())
        }
    } if {
        is_same_number(f64x2(left)[i], f64x2(left)[i])
            && is_same_number(f64x2(right)[i], f64x2(right)[i])
    }
    /// The larger one of both, if both are numbers. `0.0` is larger than `-0.0`.
    fn vmaxq_f64(left: float64x2_t, right: float64x2_t) -> float64x2_t: f64x2[i < 2] = {
        if is_larger_number(f64x2(left)[i], f64x2(right)[i]) {
            f64x2(left)[i]
        } else if is_larger_number(f64x2(right)[i], f64x2(left)[i]) {
            f64x2(right)[i]
        } else {
            f64::from_bits(f64x2(left)[i].to_bits() & f64x2(right)[i].to_bits())
        }
    } if {
        is_same_number(f64x2(left)[i], f64x2(left)[i])
            && is_same_number(f64x2(right)[i], f64x2(right)[i])
    }
    /// Multiplies the four bytes of each lane, and adds the products to that of `sum`.
    fn vdotq_u32(
        sum: uint32x4_t,
        left: uint8x16_t,
        right: uint8x16_t,
    ) -> uint32x4_t: u32x4[i < 4] = {
        u32x4(sum)[i].wrapping_add(
            (u8x16(left)[4 * i] as ExactNumber * u8x16(right)[4 * i] as ExactNumber
            + u8x16(left)[4 * i + 1] as ExactNumber * u8x16(right)[4 * i + 1] as ExactNumber
            + u8x16(left)[4 * i + 2] as ExactNumber * u8x16(right)[4 * i + 2] as ExactNumber
            + u8x16(left)[4 * i + 3] as ExactNumber * u8x16(right)[4 * i + 3] as ExactNumber) as u32,
        )
    }
    /// Multiplies the four bytes of each lane, and adds the products to that of `sum`.
    fn vdotq_s32(sum: int32x4_t, left: int8x16_t, right: int8x16_t) -> int32x4_t: i32x4[i < 4] = {
        i32x4(sum)[i].wrapping_add(
            (i8x16(left)[4 * i] as ExactNumber * i8x16(right)[4 * i] as ExactNumber
            + i8x16(left)[4 * i + 1] as ExactNumber * i8x16(right)[4 * i + 1] as ExactNumber
            + i8x16(left)[4 * i + 2] as ExactNumber * i8x16(right)[4 * i + 2] as ExactNumber
            + i8x16(left)[4 * i + 3] as ExactNumber * i8x16(right)[4 * i + 3] as ExactNumber) as i32,
        )
    }
}

/// Instructions of which something is promised that is not a calculation. `{ .. }` is true for the
/// number that they return.
macro_rules! promise_facts {
    ($(
        $(#[$attribute:meta])*
        fn $name:ident($input:ident: $type:ident) -> ($result:ident: $number:ident) = $promised:tt
    )+) => {
        $(
        declare_instruction! {
            $(#[$attribute])*
            fn $name [] ($input: $type) -> ($result: $number)
            requires [] []
            ensures [$promised,]
            { arch::$name($input) }
        }

        #[cfg(test)]
        mod $name {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random};

            #[test]
            fn keeps_its_promise() {
                let mut random = Random::new();
                for _ in 0..ROUNDS {
                    let $input: $type = random.create_register();
                    let $result = super::$name($input);
                    let is_true = $promised;
                    assert!(is_true);
                }
            }
        }
        )+
    };
}

/// Instructions that make one number of all lanes, which are listed after `lanes`.
macro_rules! promise_reductions {
    ($(
        $type:ident as $view:ident of $lane:ident -> $wide:ident, lanes $($i:literal)+:
            $sum:ident, $wide_sum:ident, $smallest:ident, $largest:ident;
    )+) => {
        promise_numbers! { $(
            /// Adds the lanes, and drops the bits that are too many.
            fn $sum(value: $type) -> $lane = {
                ($($view(value)[$i] as ExactNumber +)+ 0) as $lane
            }
            /// Adds the lanes. The sum always fits.
            fn $wide_sum(value: $type) -> $wide = {
                ($($view(value)[$i] as ExactNumber +)+ 0) as $wide
            }
        )+ }

        promise_facts! { $(
            /// The smallest lane.
            fn $smallest(value: $type) -> (smallest: $lane) = {
                ($(smallest <= $view(value)[$i])&&+) && ($(smallest == $view(value)[$i])||+)
            }
            /// The largest lane.
            fn $largest(value: $type) -> (largest: $lane) = {
                ($(largest >= $view(value)[$i])&&+) && ($(largest == $view(value)[$i])||+)
            }
        )+ }
    };
}

promise_reductions! {
    int8x16_t as i8x16 of i8 -> i16, lanes 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15:
        vaddvq_s8, vaddlvq_s8, vminvq_s8, vmaxvq_s8;
    int16x8_t as i16x8 of i16 -> i32, lanes 0 1 2 3 4 5 6 7:
        vaddvq_s16, vaddlvq_s16, vminvq_s16, vmaxvq_s16;
    int32x4_t as i32x4 of i32 -> i64, lanes 0 1 2 3:
        vaddvq_s32, vaddlvq_s32, vminvq_s32, vmaxvq_s32;
    uint8x16_t as u8x16 of u8 -> u16, lanes 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15:
        vaddvq_u8, vaddlvq_u8, vminvq_u8, vmaxvq_u8;
    uint16x8_t as u16x8 of u16 -> u32, lanes 0 1 2 3 4 5 6 7:
        vaddvq_u16, vaddlvq_u16, vminvq_u16, vmaxvq_u16;
    uint32x4_t as u32x4 of u32 -> u64, lanes 0 1 2 3:
        vaddvq_u32, vaddlvq_u32, vminvq_u32, vmaxvq_u32;
}

promise_numbers! {
    /// Adds the lanes, and drops the bits that are too many.
    fn vaddvq_s64(value: int64x2_t) -> i64 = { i64x2(value)[0].wrapping_add(i64x2(value)[1]) }
    /// Adds the lanes, and drops the bits that are too many.
    fn vaddvq_u64(value: uint64x2_t) -> u64 = { u64x2(value)[0].wrapping_add(u64x2(value)[1]) }
    /// Takes one byte into the checksum CRC-32C.
    fn __crc32cb(checksum: u32, value: u8) -> u32 = {
        take_into_checksum((checksum ^ value as u32) as u64, 8) as u32
    }
    /// Takes four bytes into the checksum CRC-32C.
    fn __crc32cw(checksum: u32, value: u32) -> u32 = {
        take_into_checksum((checksum ^ value) as u64, 32) as u32
    }
    /// Takes eight bytes into the checksum CRC-32C.
    fn __crc32cd(checksum: u32, value: u64) -> u32 = {
        take_into_checksum(checksum as u64 ^ value, 64) as u32
    }
}
