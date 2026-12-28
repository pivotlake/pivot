//! Instructions whose result has lanes of another type.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::bits::{find_u16, find_u32, find_u64};
#[cfg(any(test, verus_only))]
use crate::simd::instructions::ExactNumber;
#[cfg(verus_only)]
use crate::sql::float::nearest_float;
#[cfg(test)]
use crate::sql::float::round_to_float as nearest_float;
#[cfg(any(test, verus_only))]
use crate::sql::float::widen_float;

macro_rules! promise_other_views {
    ($(
        $signed:ident as $signed_view:ident, $unsigned:ident as $unsigned_view:ident:
            [$signed_lane:ident, $unsigned_lane:ident; $count:literal]: $to_unsigned:ident, $to_signed:ident;
    )+) => {
        promise_lanes! { $(
            /// The same bits.
            fn $to_unsigned(value: $signed) -> $unsigned: $unsigned_view[i < $count] = {
                $signed_view(value)[i] as $unsigned_lane
            }
            /// The same bits.
            fn $to_signed(value: $unsigned) -> $signed: $signed_view[i < $count] = {
                $unsigned_view(value)[i] as $signed_lane
            }
        )+ }
    };
}

promise_other_views! {
    int8x16_t as i8x16, uint8x16_t as u8x16: [i8, u8; 16]: vreinterpretq_u8_s8, vreinterpretq_s8_u8;
    int16x8_t as i16x8, uint16x8_t as u16x8:
        [i16, u16; 8]: vreinterpretq_u16_s16, vreinterpretq_s16_u16;
    int32x4_t as i32x4, uint32x4_t as u32x4:
        [i32, u32; 4]: vreinterpretq_u32_s32, vreinterpretq_s32_u32;
    int64x2_t as i64x2, uint64x2_t as u64x2:
        [i64, u64; 2]: vreinterpretq_u64_s64, vreinterpretq_s64_u64;
}

promise_lanes! {
    /// The same bits. The less significant half of a number comes first.
    fn vreinterpretq_u32_u64(value: uint64x2_t) -> uint32x4_t: u32x4[i < 4] = {
        if i % 2 == 0 { u64x2(value)[i / 2] as u32 } else { (u64x2(value)[i / 2] >> 32) as u32 }
    }
    /// The same bits. The less significant half of a number comes first.
    fn vreinterpretq_u16_u32(value: uint32x4_t) -> uint16x8_t: u16x8[i < 8] = {
        if i % 2 == 0 { u32x4(value)[i / 2] as u16 } else { (u32x4(value)[i / 2] >> 16) as u16 }
    }
    /// The same bits. The less significant half of a number comes first.
    fn vreinterpretq_u8_u16(value: uint16x8_t) -> uint8x16_t: u8x16[i < 16] = {
        if i % 2 == 0 { u16x8(value)[i / 2] as u8 } else { (u16x8(value)[i / 2] >> 8) as u8 }
    }
    /// The same bits. The less significant half of a number comes first.
    fn vreinterpretq_u64_u32(value: uint32x4_t) -> uint64x2_t: u64x2[i < 2] = {
        u32x4(value)[2 * i] as u64 | (u32x4(value)[2 * i + 1] as u64) << 32
    }
    /// The same bits. The less significant half of a number comes first.
    fn vreinterpretq_u32_u16(value: uint16x8_t) -> uint32x4_t: u32x4[i < 4] = {
        u16x8(value)[2 * i] as u32 | (u16x8(value)[2 * i + 1] as u32) << 16
    }
    /// The same bits. The least significant byte of a number comes first.
    fn vreinterpretq_u64_u8(value: uint8x16_t) -> uint64x2_t: u64x2[i < 2] = {
        find_u64(u8x16(value), i)
    }
    /// The same bits. The least significant byte of a number comes first.
    fn vreinterpretq_u32_u8(value: uint8x16_t) -> uint32x4_t: u32x4[i < 4] = {
        find_u32(u8x16(value), i)
    }
    /// The same bits. The least significant byte of a number comes first.
    fn vreinterpretq_u16_u8(value: uint8x16_t) -> uint16x8_t: u16x8[i < 8] = {
        find_u16(u8x16(value), i)
    }
    /// The bits of each float.
    fn vreinterpretq_u64_f64(value: float64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        f64x2(value)[i].to_bits()
    }
    /// The floats that have these bits.
    fn vreinterpretq_f64_u64(value: uint64x2_t) -> float64x2_t: f64x2[i < 2] = {
        f64::from_bits(u64x2(value)[i])
    }
    /// The bits of each float.
    fn vreinterpretq_u32_f32(value: float32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        f32x4(value)[i].to_bits()
    }
    /// The floats that have these bits.
    fn vreinterpretq_f32_u32(value: uint32x4_t) -> float32x4_t: f32x4[i < 4] = {
        f32::from_bits(u32x4(value)[i])
    }
    /// The first two lanes, as larger floats.
    fn vcvt_low_f64_f32(value: float32x4_t) -> float64x2_t: f64x2[i < 2] = {
        widen_float(f32x4(value)[i])
    } by {
        arch::vcvt_f64_f32(arch::vget_low_f32(value))
    }
    /// The last two lanes, as larger floats.
    fn vcvt_high_f64_f32(value: float32x4_t) -> float64x2_t: f64x2[i < 2] = {
        widen_float(f32x4(value)[i + 2])
    }
    /// The float that is closest to each integer.
    fn vcvtq_f64_s64(value: int64x2_t) -> float64x2_t: f64x2[i < 2] = {
        nearest_float(i64x2(value)[i] as ExactNumber)
    }
    /// The float that is closest to each integer.
    fn vcvtq_f64_u64(value: uint64x2_t) -> float64x2_t: f64x2[i < 2] = {
        nearest_float(u64x2(value)[i] as ExactNumber)
    }
}

macro_rules! promise_wider_lanes {
    ($(
        $type:ident as $view:ident -> $wide:ident as $wide_view:ident:
            [$lane:ident; $count:literal]:
            $low:ident by $widen:ident and $half:ident, $high:ident;
    )+) => {
        promise_lanes! { $(
            /// The first half of the lanes, as larger numbers.
            fn $low(value: $type) -> $wide: $wide_view[i < $count] = {
                $view(value)[i] as $lane
            } by {
                arch::$widen(arch::$half(value))
            }
            /// The second half of the lanes, as larger numbers.
            fn $high(value: $type) -> $wide: $wide_view[i < $count] = {
                $view(value)[i + $count] as $lane
            }
        )+ }
    };
}

promise_wider_lanes! {
    int8x16_t as i8x16 -> int16x8_t as i16x8: [i16; 8]:
        vmovl_low_s8 by vmovl_s8 and vget_low_s8, vmovl_high_s8;
    int16x8_t as i16x8 -> int32x4_t as i32x4: [i32; 4]:
        vmovl_low_s16 by vmovl_s16 and vget_low_s16, vmovl_high_s16;
    int32x4_t as i32x4 -> int64x2_t as i64x2: [i64; 2]:
        vmovl_low_s32 by vmovl_s32 and vget_low_s32, vmovl_high_s32;
    uint8x16_t as u8x16 -> uint16x8_t as u16x8: [u16; 8]:
        vmovl_low_u8 by vmovl_u8 and vget_low_u8, vmovl_high_u8;
    uint16x8_t as u16x8 -> uint32x4_t as u32x4: [u32; 4]:
        vmovl_low_u16 by vmovl_u16 and vget_low_u16, vmovl_high_u16;
    uint32x4_t as u32x4 -> uint64x2_t as u64x2: [u64; 2]:
        vmovl_low_u32 by vmovl_u32 and vget_low_u32, vmovl_high_u32;
}

macro_rules! promise_smaller_lanes {
    ($(
        $type:ident as $view:ident -> $small:ident as $small_view:ident:
            [$lane:ident; $count:literal = 2 * $half:literal]: $both:ident by $low:ident and $high:ident;
    )+) => {
        promise_lanes! { $(
            /// The lanes of `low` and then those of `high`, each as the integer closest to it that
            /// the smaller lane can have.
            fn $both(low: $type, high: $type) -> $small: $small_view[i < $count] = {
                let value = (if i < $half { $view(low)[i] } else { $view(high)[i - $half] }) as ExactNumber;
                if value < $lane::MIN as ExactNumber {
                    $lane::MIN
                } else if value > $lane::MAX as ExactNumber {
                    $lane::MAX
                } else {
                    value as $lane
                }
            } by {
                arch::$high(arch::$low(low), high)
            }
        )+ }
    };
}

promise_smaller_lanes! {
    int16x8_t as i16x8 -> int8x16_t as i8x16: [i8; 16 = 2 * 8]:
        vqmovn_both_s16 by vqmovn_s16 and vqmovn_high_s16;
    int32x4_t as i32x4 -> int16x8_t as i16x8: [i16; 8 = 2 * 4]:
        vqmovn_both_s32 by vqmovn_s32 and vqmovn_high_s32;
    int64x2_t as i64x2 -> int32x4_t as i32x4: [i32; 4 = 2 * 2]:
        vqmovn_both_s64 by vqmovn_s64 and vqmovn_high_s64;
    uint16x8_t as u16x8 -> uint8x16_t as u8x16: [u8; 16 = 2 * 8]:
        vqmovn_both_u16 by vqmovn_u16 and vqmovn_high_u16;
    uint32x4_t as u32x4 -> uint16x8_t as u16x8: [u16; 8 = 2 * 4]:
        vqmovn_both_u32 by vqmovn_u32 and vqmovn_high_u32;
    uint64x2_t as u64x2 -> uint32x4_t as u32x4: [u32; 4 = 2 * 2]:
        vqmovn_both_u64 by vqmovn_u64 and vqmovn_high_u64;
    int16x8_t as i16x8 -> uint8x16_t as u8x16: [u8; 16 = 2 * 8]:
        vqmovun_both_s16 by vqmovun_s16 and vqmovun_high_s16;
    int32x4_t as i32x4 -> uint16x8_t as u16x8: [u16; 8 = 2 * 4]:
        vqmovun_both_s32 by vqmovun_s32 and vqmovun_high_s32;
    int64x2_t as i64x2 -> uint32x4_t as u32x4: [u32; 4 = 2 * 2]:
        vqmovun_both_s64 by vqmovun_s64 and vqmovun_high_s64;
}
