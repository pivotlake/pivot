//! Instructions that mark lanes, and those that choose by such marks.

use super::*;
#[cfg(any(test, verus_only))]
use crate::sql::float::widen_float;
#[cfg(any(test, verus_only))]
use crate::sql::float_order::{is_larger_number, is_same_number};

promise_comparisons! {
    int8x16_t as i8x16 -> uint8x16_t as u8x16: [u8; 16]: vceqq_s8, vcgtq_s8, vcgeq_s8;
    int16x8_t as i16x8 -> uint16x8_t as u16x8: [u16; 8]: vceqq_s16, vcgtq_s16, vcgeq_s16;
    int32x4_t as i32x4 -> uint32x4_t as u32x4: [u32; 4]: vceqq_s32, vcgtq_s32, vcgeq_s32;
    int64x2_t as i64x2 -> uint64x2_t as u64x2: [u64; 2]: vceqq_s64, vcgtq_s64, vcgeq_s64;
    uint8x16_t as u8x16 -> uint8x16_t as u8x16: [u8; 16]: vceqq_u8, vcgtq_u8, vcgeq_u8;
    uint16x8_t as u16x8 -> uint16x8_t as u16x8: [u16; 8]: vceqq_u16, vcgtq_u16, vcgeq_u16;
    uint32x4_t as u32x4 -> uint32x4_t as u32x4: [u32; 4]: vceqq_u32, vcgtq_u32, vcgeq_u32;
    uint64x2_t as u64x2 -> uint64x2_t as u64x2: [u64; 2]: vceqq_u64, vcgtq_u64, vcgeq_u64;
}

macro_rules! promise_marks_and_choices {
    ($($type:ident as $view:ident: [$lane:ident; $count:literal]: $have_common_bits:ident, $choose:ident;)+) => {
        promise_lanes! { $(
            /// All bits of a lane are set where `left` and `right` have a bit in common.
            fn $have_common_bits(left: $type, right: $type) -> $type: $view[i < $count] = {
                if $view(left)[i] & $view(right)[i] != 0 { $lane::MAX } else { 0 }
            }
            /// The bits of `left` where `marks` has a bit set, and those of `right` elsewhere.
            fn $choose(marks: $type, left: $type, right: $type) -> $type: $view[i < $count] = {
                ($view(left)[i] & $view(marks)[i]) | ($view(right)[i] & !$view(marks)[i])
            }
        )+ }
    };
}

promise_marks_and_choices! {
    uint8x16_t as u8x16: [u8; 16]: vtstq_u8, vbslq_u8;
    uint16x8_t as u16x8: [u16; 8]: vtstq_u16, vbslq_u16;
    uint32x4_t as u32x4: [u32; 4]: vtstq_u32, vbslq_u32;
    uint64x2_t as u64x2: [u64; 2]: vtstq_u64, vbslq_u64;
}

promise_lanes! {
    /// All bits of a lane are set where both are the same number.
    fn vceqq_f64(left: float64x2_t, right: float64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        if is_same_number(f64x2(left)[i], f64x2(right)[i]) { u64::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is the larger number.
    fn vcgtq_f64(left: float64x2_t, right: float64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        if is_larger_number(f64x2(left)[i], f64x2(right)[i]) { u64::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is the larger number or the same.
    fn vcgeq_f64(left: float64x2_t, right: float64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        if is_larger_number(f64x2(left)[i], f64x2(right)[i])
            || is_same_number(f64x2(left)[i], f64x2(right)[i])
        {
            u64::MAX
        } else {
            0
        }
    }
    /// All bits of a lane are set where both are the same number.
    fn vceqq_f32(left: float32x4_t, right: float32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        let (left, right) = (widen_float(f32x4(left)[i]), widen_float(f32x4(right)[i]));
        if is_same_number(left, right) { u32::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is the larger number.
    fn vcgtq_f32(left: float32x4_t, right: float32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        let (left, right) = (widen_float(f32x4(left)[i]), widen_float(f32x4(right)[i]));
        if is_larger_number(left, right) { u32::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is the larger number or the same.
    fn vcgeq_f32(left: float32x4_t, right: float32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        let (left, right) = (widen_float(f32x4(left)[i]), widen_float(f32x4(right)[i]));
        if is_larger_number(left, right) || is_same_number(left, right) { u32::MAX } else { 0 }
    }
    /// The bits of `left` where `marks` has a bit set, and those of `right` elsewhere.
    fn vbslq_f64(
        marks: uint64x2_t,
        left: float64x2_t,
        right: float64x2_t,
    ) -> float64x2_t: f64x2[i < 2] = {
        f64::from_bits((f64x2(left)[i].to_bits() & u64x2(marks)[i])
            | (f64x2(right)[i].to_bits() & !u64x2(marks)[i]))
    }
    /// The bits of `left` where `marks` has a bit set, and those of `right` elsewhere.
    fn vbslq_f32(
        marks: uint32x4_t,
        left: float32x4_t,
        right: float32x4_t,
    ) -> float32x4_t: f32x4[i < 4] = {
        f32::from_bits((f32x4(left)[i].to_bits() & u32x4(marks)[i])
            | (f32x4(right)[i].to_bits() & !u32x4(marks)[i]))
    }
    /// Four bits of each byte, so that a register of marks fits into one number: all four are set
    /// where all bits of the byte are, and none where none is.
    fn narrow_marks(marks: uint8x16_t) -> u64: split_marks[i < 16] = {
        if i % 2 == 0 { (u8x16(marks)[i] >> 4) as u64 } else { (u8x16(marks)[i] & 15) as u64 }
    } by {
        arch::vget_lane_u64::<0>(
            arch::vreinterpret_u64_u8(arch::vshrn_n_u16::<4>(arch::vreinterpretq_u16_u8(marks))),
        )
    }
}

verus! {

/// What the 64 bits of `marks` are, four at a time, with the least significant ones first.
pub open spec fn split_marks(marks: u64) -> Seq<u64> {
    Seq::new(16, |i: int| (marks >> (4 * i) as u64) & 15)
}

} // verus!
#[cfg(test)]
fn split_marks(marks: u64) -> [u64; 16] {
    std::array::from_fn(|i| (marks >> (4 * i)) & 15)
}
