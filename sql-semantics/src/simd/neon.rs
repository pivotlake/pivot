//! The instructions of aarch64. Each register has 16 bytes.

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
#[cfg(any(test, verus_only))]
use crate::simd::float_order::{is_larger_number, is_same_number};
#[cfg(any(test, verus_only))]
use crate::sql::float::{add_floats, divide_floats, multiply_floats, subtract_floats, widen_float};
#[cfg(not(verus_only))]
use core::arch::aarch64 as arch;
pub use core::arch::aarch64::{
    float32x4_t, float64x2_t, int32x4_t, int64x2_t, uint8x16_t, uint16x8_t, uint32x4_t, uint64x2_t,
};
use vstd::prelude::*;

/// What the lanes of a register are, the first one of which comes first in memory.
macro_rules! view_registers {
    ($($type:ident as $view:ident: [$lane:ident; $count:literal], $specification:ident)+) => {
        $(verus! {

        #[verifier::external_type_specification]
        #[verifier::external_body]
        pub struct $specification($type);

        pub uninterp spec fn $view(register: $type) -> [$lane; $count];

        } // verus!
        #[cfg(test)]
        fn $view(register: $type) -> [$lane; $count] {
            // SAFETY: both have the same size, and any bits are right for both.
            unsafe { std::mem::transmute(register) }
        }
        )+
    };
}

view_registers! {
    int64x2_t as i64x2: [i64; 2], ExInt64x2
    uint64x2_t as u64x2: [u64; 2], ExUint64x2
    float64x2_t as f64x2: [f64; 2], ExFloat64x2
    int32x4_t as i32x4: [i32; 4], ExInt32x4
    uint32x4_t as u32x4: [u32; 4], ExUint32x4
    float32x4_t as f32x4: [f32; 4], ExFloat32x4
    uint16x8_t as u16x8: [u16; 8], ExUint16x8
    uint8x16_t as u8x16: [u8; 16], ExUint8x16
}

promise_memory! {
    int64x2_t as i64x2: [i64; 2], vld1q_s64, vst1q_s64, vdupq_n_s64
    uint64x2_t as u64x2: [u64; 2], vld1q_u64, vst1q_u64, vdupq_n_u64
    float64x2_t as f64x2: [f64; 2], vld1q_f64, vst1q_f64, vdupq_n_f64
    int32x4_t as i32x4: [i32; 4], vld1q_s32, vst1q_s32, vdupq_n_s32
    uint32x4_t as u32x4: [u32; 4], vld1q_u32, vst1q_u32, vdupq_n_u32
    float32x4_t as f32x4: [f32; 4], vld1q_f32, vst1q_f32, vdupq_n_f32
    uint16x8_t as u16x8: [u16; 8], vld1q_u16, vst1q_u16, vdupq_n_u16
    uint8x16_t as u8x16: [u8; 16], vld1q_u8, vst1q_u8, vdupq_n_u8
}

verus! {

/// The byte at a position, or 0 if there is none.
pub open spec fn find_byte(bytes: [u8; 16], position: u8) -> u8 {
    if position < 16 {
        bytes[position as int]
    } else {
        0
    }
}

/// The number that eight bytes are, the least significant one of which comes first.
pub open spec fn find_u64(bytes: [u8; 16], i: int) -> u64 {
    number_of(bytes@.subrange(8 * i, 8 * i + 8)) as u64
}

/// The number that four bytes are, the least significant one of which comes first.
pub open spec fn find_u32(bytes: [u8; 16], i: int) -> u32 {
    number_of(bytes@.subrange(4 * i, 4 * i + 4)) as u32
}

/// What the 64 bits of `marks` are, four at a time, with the least significant ones first.
pub open spec fn split_marks(marks: u64) -> Seq<u64> {
    Seq::new(16, |i: int| (marks >> (4 * i) as u64) & 15)
}

} // verus!
#[cfg(test)]
fn find_byte(bytes: [u8; 16], position: u8) -> u8 {
    bytes.get(usize::from(position)).copied().unwrap_or(0)
}

#[cfg(test)]
fn find_u64(bytes: [u8; 16], i: usize) -> u64 {
    u64::from_le_bytes(*bytes[8 * i..].first_chunk().unwrap())
}

#[cfg(test)]
fn find_u32(bytes: [u8; 16], i: usize) -> u32 {
    u32::from_le_bytes(*bytes[4 * i..].first_chunk().unwrap())
}

#[cfg(test)]
fn split_marks(marks: u64) -> [u64; 16] {
    std::array::from_fn(|i| (marks >> (4 * i)) & 15)
}

promise_lanes! {
    /// All bits of a lane are set where `left` is the same as `right`.
    fn vceqq_s64(left: int64x2_t, right: int64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        if i64x2(left)[i] == i64x2(right)[i] { u64::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is larger than `right`.
    fn vcgtq_s64(left: int64x2_t, right: int64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        if i64x2(left)[i] > i64x2(right)[i] { u64::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is at least `right`.
    fn vcgeq_s64(left: int64x2_t, right: int64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        if i64x2(left)[i] >= i64x2(right)[i] { u64::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is the same as `right`.
    fn vceqq_u64(left: uint64x2_t, right: uint64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        if u64x2(left)[i] == u64x2(right)[i] { u64::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is larger than `right`.
    fn vcgtq_u64(left: uint64x2_t, right: uint64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        if u64x2(left)[i] > u64x2(right)[i] { u64::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is at least `right`.
    fn vcgeq_u64(left: uint64x2_t, right: uint64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        if u64x2(left)[i] >= u64x2(right)[i] { u64::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is the same as `right`.
    fn vceqq_s32(left: int32x4_t, right: int32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        if i32x4(left)[i] == i32x4(right)[i] { u32::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is larger than `right`.
    fn vcgtq_s32(left: int32x4_t, right: int32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        if i32x4(left)[i] > i32x4(right)[i] { u32::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is at least `right`.
    fn vcgeq_s32(left: int32x4_t, right: int32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        if i32x4(left)[i] >= i32x4(right)[i] { u32::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is the same as `right`.
    fn vceqq_u32(left: uint32x4_t, right: uint32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        if u32x4(left)[i] == u32x4(right)[i] { u32::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is larger than `right`.
    fn vcgtq_u32(left: uint32x4_t, right: uint32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        if u32x4(left)[i] > u32x4(right)[i] { u32::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is at least `right`.
    fn vcgeq_u32(left: uint32x4_t, right: uint32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        if u32x4(left)[i] >= u32x4(right)[i] { u32::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is the same as `right`.
    fn vceqq_u8(left: uint8x16_t, right: uint8x16_t) -> uint8x16_t: u8x16[i < 16] = {
        if u8x16(left)[i] == u8x16(right)[i] { u8::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is larger than `right`.
    fn vcgtq_u8(left: uint8x16_t, right: uint8x16_t) -> uint8x16_t: u8x16[i < 16] = {
        if u8x16(left)[i] > u8x16(right)[i] { u8::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is at least `right`.
    fn vcgeq_u8(left: uint8x16_t, right: uint8x16_t) -> uint8x16_t: u8x16[i < 16] = {
        if u8x16(left)[i] >= u8x16(right)[i] { u8::MAX } else { 0 }
    }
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
    /// The bits that both have.
    fn vandq_u64(left: uint64x2_t, right: uint64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        u64x2(left)[i] & u64x2(right)[i]
    }
    /// The bits that one of them has.
    fn vorrq_u64(left: uint64x2_t, right: uint64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        u64x2(left)[i] | u64x2(right)[i]
    }
    /// The bits that only one of them has.
    fn veorq_u64(left: uint64x2_t, right: uint64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        u64x2(left)[i] ^ u64x2(right)[i]
    }
    /// The bits of `left` that `right` does not have.
    fn vbicq_u64(left: uint64x2_t, right: uint64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        u64x2(left)[i] & !u64x2(right)[i]
    }
    /// The bits that both have.
    fn vandq_u32(left: uint32x4_t, right: uint32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        u32x4(left)[i] & u32x4(right)[i]
    }
    /// The bits that one of them has.
    fn vorrq_u32(left: uint32x4_t, right: uint32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        u32x4(left)[i] | u32x4(right)[i]
    }
    /// The bits that only one of them has.
    fn veorq_u32(left: uint32x4_t, right: uint32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        u32x4(left)[i] ^ u32x4(right)[i]
    }
    /// The bits of `left` that `right` does not have.
    fn vbicq_u32(left: uint32x4_t, right: uint32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        u32x4(left)[i] & !u32x4(right)[i]
    }
    /// The bits that both have.
    fn vandq_u16(left: uint16x8_t, right: uint16x8_t) -> uint16x8_t: u16x8[i < 8] = {
        u16x8(left)[i] & u16x8(right)[i]
    }
    /// The bits that one of them has.
    fn vorrq_u16(left: uint16x8_t, right: uint16x8_t) -> uint16x8_t: u16x8[i < 8] = {
        u16x8(left)[i] | u16x8(right)[i]
    }
    /// The bits that only one of them has.
    fn veorq_u16(left: uint16x8_t, right: uint16x8_t) -> uint16x8_t: u16x8[i < 8] = {
        u16x8(left)[i] ^ u16x8(right)[i]
    }
    /// The bits of `left` that `right` does not have.
    fn vbicq_u16(left: uint16x8_t, right: uint16x8_t) -> uint16x8_t: u16x8[i < 8] = {
        u16x8(left)[i] & !u16x8(right)[i]
    }
    /// The bits that both have.
    fn vandq_u8(left: uint8x16_t, right: uint8x16_t) -> uint8x16_t: u8x16[i < 16] = {
        u8x16(left)[i] & u8x16(right)[i]
    }
    /// The bits that one of them has.
    fn vorrq_u8(left: uint8x16_t, right: uint8x16_t) -> uint8x16_t: u8x16[i < 16] = {
        u8x16(left)[i] | u8x16(right)[i]
    }
    /// The bits that only one of them has.
    fn veorq_u8(left: uint8x16_t, right: uint8x16_t) -> uint8x16_t: u8x16[i < 16] = {
        u8x16(left)[i] ^ u8x16(right)[i]
    }
    /// The bits of `left` that `right` does not have.
    fn vbicq_u8(left: uint8x16_t, right: uint8x16_t) -> uint8x16_t: u8x16[i < 16] = {
        u8x16(left)[i] & !u8x16(right)[i]
    }
    /// Adds, and drops the bits that are too many.
    fn vaddq_s64(left: int64x2_t, right: int64x2_t) -> int64x2_t: i64x2[i < 2] = {
        i64x2(left)[i].wrapping_add(i64x2(right)[i])
    }
    /// Subtracts, and drops the bits that are too many.
    fn vsubq_s64(left: int64x2_t, right: int64x2_t) -> int64x2_t: i64x2[i < 2] = {
        i64x2(left)[i].wrapping_sub(i64x2(right)[i])
    }
    /// Adds, and drops the bits that are too many.
    fn vaddq_u64(left: uint64x2_t, right: uint64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        u64x2(left)[i].wrapping_add(u64x2(right)[i])
    }
    /// Subtracts, and drops the bits that are too many.
    fn vsubq_u64(left: uint64x2_t, right: uint64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        u64x2(left)[i].wrapping_sub(u64x2(right)[i])
    }
    /// Adds, and drops the bits that are too many.
    fn vaddq_s32(left: int32x4_t, right: int32x4_t) -> int32x4_t: i32x4[i < 4] = {
        i32x4(left)[i].wrapping_add(i32x4(right)[i])
    }
    /// Subtracts, and drops the bits that are too many.
    fn vsubq_s32(left: int32x4_t, right: int32x4_t) -> int32x4_t: i32x4[i < 4] = {
        i32x4(left)[i].wrapping_sub(i32x4(right)[i])
    }
    /// Adds, and drops the bits that are too many.
    fn vaddq_u32(left: uint32x4_t, right: uint32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        u32x4(left)[i].wrapping_add(u32x4(right)[i])
    }
    /// Subtracts, and drops the bits that are too many.
    fn vsubq_u32(left: uint32x4_t, right: uint32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        u32x4(left)[i].wrapping_sub(u32x4(right)[i])
    }
    /// Adds, and drops the bits that are too many.
    fn vaddq_u16(left: uint16x8_t, right: uint16x8_t) -> uint16x8_t: u16x8[i < 8] = {
        u16x8(left)[i].wrapping_add(u16x8(right)[i])
    }
    /// Subtracts, and drops the bits that are too many.
    fn vsubq_u16(left: uint16x8_t, right: uint16x8_t) -> uint16x8_t: u16x8[i < 8] = {
        u16x8(left)[i].wrapping_sub(u16x8(right)[i])
    }
    /// Adds, and drops the bits that are too many.
    fn vaddq_u8(left: uint8x16_t, right: uint8x16_t) -> uint8x16_t: u8x16[i < 16] = {
        u8x16(left)[i].wrapping_add(u8x16(right)[i])
    }
    /// Subtracts, and drops the bits that are too many.
    fn vsubq_u8(left: uint8x16_t, right: uint8x16_t) -> uint8x16_t: u8x16[i < 16] = {
        u8x16(left)[i].wrapping_sub(u8x16(right)[i])
    }
    /// The sum of both, as `sql::float` has it.
    fn vaddq_f64(left: float64x2_t, right: float64x2_t) -> float64x2_t: f64x2[i < 2] = {
        add_floats(f64x2(left)[i], f64x2(right)[i])
    }
    /// The difference of both, as `sql::float` has it.
    fn vsubq_f64(left: float64x2_t, right: float64x2_t) -> float64x2_t: f64x2[i < 2] = {
        subtract_floats(f64x2(left)[i], f64x2(right)[i])
    }
    /// The product of both, as `sql::float` has it.
    fn vmulq_f64(left: float64x2_t, right: float64x2_t) -> float64x2_t: f64x2[i < 2] = {
        multiply_floats(f64x2(left)[i], f64x2(right)[i])
    }
    /// The quotient of both, as `sql::float` has it.
    fn vdivq_f64(left: float64x2_t, right: float64x2_t) -> float64x2_t: f64x2[i < 2] = {
        divide_floats(f64x2(left)[i], f64x2(right)[i])
    }
    /// The lanes of `left` with an even number, and then those of `right`.
    fn vuzp1q_u32(left: uint32x4_t, right: uint32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        if i < 2 { u32x4(left)[2 * i] } else { u32x4(right)[2 * i - 4] }
    }
    /// The lanes of `left` with an even number, and then those of `right`.
    fn vuzp1q_u16(left: uint16x8_t, right: uint16x8_t) -> uint16x8_t: u16x8[i < 8] = {
        if i < 4 { u16x8(left)[2 * i] } else { u16x8(right)[2 * i - 8] }
    }
    /// The lanes of `left` with an even number, and then those of `right`.
    fn vuzp1q_u8(left: uint8x16_t, right: uint8x16_t) -> uint8x16_t: u8x16[i < 16] = {
        if i < 8 { u8x16(left)[2 * i] } else { u8x16(right)[2 * i - 16] }
    }
    /// The bytes of `bytes` at the positions in `positions`, and 0 where there is no such position.
    fn vqtbl1q_u8(bytes: uint8x16_t, positions: uint8x16_t) -> uint8x16_t: u8x16[i < 16] = {
        find_byte(u8x16(bytes), u8x16(positions)[i])
    }
    /// The same bits.
    fn vreinterpretq_u64_s64(value: int64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        i64x2(value)[i] as u64
    }
    /// The same bits.
    fn vreinterpretq_s64_u64(value: uint64x2_t) -> int64x2_t: i64x2[i < 2] = {
        u64x2(value)[i] as i64
    }
    /// The same bits.
    fn vreinterpretq_u32_s32(value: int32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        i32x4(value)[i] as u32
    }
    /// The same bits.
    fn vreinterpretq_s32_u32(value: uint32x4_t) -> int32x4_t: i32x4[i < 4] = {
        u32x4(value)[i] as i32
    }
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
    /// The first half of the lanes, as larger numbers.
    fn vmovl_low_s32(value: int32x4_t) -> int64x2_t: i64x2[i < 2] = {
        i32x4(value)[i] as i64
    } by {
        arch::vmovl_s32(arch::vget_low_s32(value))
    }
    /// The second half of the lanes, as larger numbers.
    fn vmovl_high_s32(value: int32x4_t) -> int64x2_t: i64x2[i < 2] = {
        i32x4(value)[i + 2] as i64
    }
    /// The first half of the lanes, as larger numbers.
    fn vmovl_low_u32(value: uint32x4_t) -> uint64x2_t: u64x2[i < 2] = {
        u32x4(value)[i] as u64
    } by {
        arch::vmovl_u32(arch::vget_low_u32(value))
    }
    /// The second half of the lanes, as larger numbers.
    fn vmovl_high_u32(value: uint32x4_t) -> uint64x2_t: u64x2[i < 2] = {
        u32x4(value)[i + 2] as u64
    }
    /// The first half of the lanes, as larger numbers.
    fn vmovl_low_u16(value: uint16x8_t) -> uint32x4_t: u32x4[i < 4] = {
        u16x8(value)[i] as u32
    } by {
        arch::vmovl_u16(arch::vget_low_u16(value))
    }
    /// The second half of the lanes, as larger numbers.
    fn vmovl_high_u16(value: uint16x8_t) -> uint32x4_t: u32x4[i < 4] = {
        u16x8(value)[i + 4] as u32
    }
    /// The first half of the lanes, as larger numbers.
    fn vmovl_low_u8(value: uint8x16_t) -> uint16x8_t: u16x8[i < 8] = {
        u8x16(value)[i] as u16
    } by {
        arch::vmovl_u8(arch::vget_low_u8(value))
    }
    /// The second half of the lanes, as larger numbers.
    fn vmovl_high_u8(value: uint8x16_t) -> uint16x8_t: u16x8[i < 8] = {
        u8x16(value)[i + 8] as u16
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

    /// The bits of `left` where `marks` has a bit set, and those of `right` elsewhere.
    fn vbslq_u64(
        marks: uint64x2_t,
        left: uint64x2_t,
        right: uint64x2_t,
    ) -> uint64x2_t: u64x2[i < 2] = {
        (u64x2(left)[i] & u64x2(marks)[i]) | (u64x2(right)[i] & !u64x2(marks)[i])
    }
    /// The bits of `left` where `marks` has a bit set, and those of `right` elsewhere.
    fn vbslq_u32(
        marks: uint32x4_t,
        left: uint32x4_t,
        right: uint32x4_t,
    ) -> uint32x4_t: u32x4[i < 4] = {
        (u32x4(left)[i] & u32x4(marks)[i]) | (u32x4(right)[i] & !u32x4(marks)[i])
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
    /// The bits of each float.
    fn vreinterpretq_u64_f64(value: float64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        f64x2(value)[i].to_bits()
    }
    /// The floats that have these bits.
    fn vreinterpretq_f64_u64(value: uint64x2_t) -> float64x2_t: f64x2[i < 2] = {
        f64::from_bits(u64x2(value)[i])
    }
    /// The same bits. The least significant byte of a number comes first.
    fn vreinterpretq_u64_u8(value: uint8x16_t) -> uint64x2_t: u64x2[i < 2] = {
        find_u64(u8x16(value), i)
    }
    /// The same bits. The least significant byte of a number comes first.
    fn vreinterpretq_u32_u8(value: uint8x16_t) -> uint32x4_t: u32x4[i < 4] = {
        find_u32(u8x16(value), i)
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

promise_shifts! {
    /// Divided by `2^BITS`, and rounded down.
    fn vshrq_n_s64(value: int64x2_t) -> int64x2_t: i64x2[i < 2] = {
        i64x2(value)[i] >> BITS
    } for BITS in [1, 32, 63] < 64
    /// Divided by `2^BITS`, and rounded down.
    fn vshrq_n_u64(value: uint64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        u64x2(value)[i] >> BITS
    } for BITS in [1, 32, 63] < 64
    /// Divided by `2^BITS`, and rounded down.
    fn vshrq_n_u32(value: uint32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        u32x4(value)[i] >> BITS
    } for BITS in [1, 16, 31] < 32
    /// The bits moved up, without those that are too many.
    fn vshlq_n_u64(value: uint64x2_t) -> uint64x2_t: u64x2[i < 2] = {
        u64x2(value)[i] << BITS
    } for BITS in [1, 32, 63] < 64
    /// The bits moved up, without those that are too many.
    fn vshlq_n_u32(value: uint32x4_t) -> uint32x4_t: u32x4[i < 4] = {
        u32x4(value)[i] << BITS
    } for BITS in [1, 16, 31] < 32
}

/// Instructions that make one number of the lanes of a register.
macro_rules! promise_numbers {
    ($(
        $(#[$attribute:meta])*
        fn $name:ident($input:ident: $type:ident) -> $number:ident = { $($promised:tt)+ }
    )+) => {
        $(verus! {

        $(#[$attribute])*
        #[verifier::external_body]
        #[inline(always)]
        pub fn $name($input: $type) -> (result: $number)
            ensures
                result == ({ $($promised)+ }),
        {
            // SAFETY: every processor that this is compiled for has the instruction.
            trusted_body!(unsafe { arch::$name($input) })
        }

        } // verus!
        )+

        #[cfg(test)]
        mod number_tests {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random};

            $(
                #[test]
                fn $name() {
                    let mut random = Random::new();
                    for _ in 0..ROUNDS {
                        let $input: $type = random.create_register();
                        assert_eq!(super::$name($input), { $($promised)+ });
                    }
                }
            )+
        }
    };
}

promise_numbers! {
    /// Adds the lanes, and drops the bits that are too many.
    fn vaddvq_s64(value: int64x2_t) -> i64 = { i64x2(value)[0].wrapping_add(i64x2(value)[1]) }
    /// Adds the lanes, and drops the bits that are too many.
    fn vaddvq_u64(value: uint64x2_t) -> u64 = { u64x2(value)[0].wrapping_add(u64x2(value)[1]) }
    /// Adds the lanes, and drops the bits that are too many.
    fn vaddvq_u32(value: uint32x4_t) -> u32 = {
        u32x4(value)[0]
            .wrapping_add(u32x4(value)[1])
            .wrapping_add(u32x4(value)[2])
            .wrapping_add(u32x4(value)[3])
    }
    /// Adds the lanes, and drops the bits that are too many.
    fn vaddvq_u16(value: uint16x8_t) -> u16 = {
        u16x8(value)[0]
            .wrapping_add(u16x8(value)[1])
            .wrapping_add(u16x8(value)[2])
            .wrapping_add(u16x8(value)[3])
            .wrapping_add(u16x8(value)[4])
            .wrapping_add(u16x8(value)[5])
            .wrapping_add(u16x8(value)[6])
            .wrapping_add(u16x8(value)[7])
    }
}
