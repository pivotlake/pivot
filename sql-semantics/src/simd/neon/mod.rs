//! The instructions of aarch64. Each register has 16 bytes.
//!
//! - `comparisons` has those that mark lanes, and choose by such marks.
//! - `calculations` has arithmetic, also of all lanes of a register, and moves bits.
//! - `floats` calculates with floats, and turns them into other numbers and back.
//! - `conversions` makes lanes of another type.
//! - `arrangements` moves lanes to other places.
//!
//! A few names are not in `core::arch`: `low` and `high` say that an instruction takes the first
//! or the second half of the lanes, and `both` that it takes two registers.

mod arrangements;
mod calculations;
mod comparisons;
mod conversions;
mod floats;

pub use arrangements::*;
pub use calculations::*;
pub use comparisons::*;
pub use conversions::*;
#[cfg(not(verus_only))]
use core::arch::aarch64 as arch;
pub use core::arch::aarch64::{
    float32x4_t, float64x2_t, int8x16_t, int16x8_t, int32x4_t, int64x2_t, uint8x16_t, uint16x8_t,
    uint32x4_t, uint64x2_t,
};
pub use floats::*;
use vstd::prelude::*;

declare_registers! {
    int8x16_t as ExInt8x16
    int16x8_t as ExInt16x8
    int32x4_t as ExInt32x4
    int64x2_t as ExInt64x2
    uint8x16_t as ExUint8x16
    uint16x8_t as ExUint16x8
    uint32x4_t as ExUint32x4
    uint64x2_t as ExUint64x2
    float32x4_t as ExFloat32x4
    float64x2_t as ExFloat64x2
}

view_registers! {
    int8x16_t as i8x16: [i8; 16]
    int16x8_t as i16x8: [i16; 8]
    int32x4_t as i32x4: [i32; 4]
    int64x2_t as i64x2: [i64; 2]
    uint8x16_t as u8x16: [u8; 16]
    uint16x8_t as u16x8: [u16; 8]
    uint32x4_t as u32x4: [u32; 4]
    uint64x2_t as u64x2: [u64; 2]
    float32x4_t as f32x4: [f32; 4]
    float64x2_t as f64x2: [f64; 2]
}

promise_memory! {
    int8x16_t as i8x16: [i8; 16], vld1q_s8, vst1q_s8, vdupq_n_s8
    int16x8_t as i16x8: [i16; 8], vld1q_s16, vst1q_s16, vdupq_n_s16
    int32x4_t as i32x4: [i32; 4], vld1q_s32, vst1q_s32, vdupq_n_s32
    int64x2_t as i64x2: [i64; 2], vld1q_s64, vst1q_s64, vdupq_n_s64
    uint8x16_t as u8x16: [u8; 16], vld1q_u8, vst1q_u8, vdupq_n_u8
    uint16x8_t as u16x8: [u16; 8], vld1q_u16, vst1q_u16, vdupq_n_u16
    uint32x4_t as u32x4: [u32; 4], vld1q_u32, vst1q_u32, vdupq_n_u32
    uint64x2_t as u64x2: [u64; 2], vld1q_u64, vst1q_u64, vdupq_n_u64
    float32x4_t as f32x4: [f32; 4], vld1q_f32, vst1q_f32, vdupq_n_f32
    float64x2_t as f64x2: [f64; 2], vld1q_f64, vst1q_f64, vdupq_n_f64
}
