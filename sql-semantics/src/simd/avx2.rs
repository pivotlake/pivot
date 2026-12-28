//! The instructions of x86_64. Each register has 32 bytes.
//!
//! A register of integers has no type for its lanes, so there is a promise for each type that it
//! can be seen as, and the last part of a name says which: `epi64` for `i64`, `epu32` for `u32`.
//! `core::arch` has only one name for some of these.

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
#[cfg(any(test, verus_only))]
use crate::simd::float_order::{is_larger_number, is_same_number};
#[cfg(any(test, verus_only))]
use crate::sql::float::{add_floats, divide_floats, multiply_floats, subtract_floats, widen_float};
#[cfg(not(verus_only))]
use core::arch::x86_64 as arch;
pub use core::arch::x86_64::{__m256, __m256d, __m256i};
use vstd::prelude::*;

#[cfg(all(not(verus_only), not(target_feature = "avx2")))]
compile_error!("pivot is compiled for processors with AVX2, see .cargo/config.toml");

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExIntegers(__m256i);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExDoubles(__m256d);

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExSingles(__m256);

} // verus!
/// What the lanes of a register are, the first one of which comes first in memory. A register of
/// integers can be seen as numbers of any type.
macro_rules! view_registers {
    ($($type:ident as $view:ident: [$lane:ident; $count:literal])+) => {
        $(verus! {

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
    __m256i as i64x4: [i64; 4]
    __m256i as u64x4: [u64; 4]
    __m256i as i32x8: [i32; 8]
    __m256i as u32x8: [u32; 8]
    __m256i as u8x32: [u8; 32]
    __m256d as f64x4: [f64; 4]
    __m256 as f32x8: [f32; 8]
}

/// Facts about seeing the same register in two ways. Nothing happens to it.
macro_rules! promise_views {
    ($(
        $(#[$attribute:meta])*
        fn $name:ident($register:ident: $type:ident): $view:ident[$i:ident < $count:literal] = { $($lane:tt)+ }
    )+) => {
        $(verus! {

        $(#[$attribute])*
        pub axiom fn $name($register: $type)
            ensures
                forall|$i: int| 0 <= $i < $count ==> #[trigger] $view($register)[$i] == ({ $($lane)+ }),
        ;

        } // verus!
        )+

        #[cfg(test)]
        mod view_tests {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random, SameBits};

            $(
                #[test]
                fn $name() {
                    let mut random = Random::new();
                    for _ in 0..ROUNDS {
                        let $register: $type = random.create_register();
                        for $i in 0..$count {
                            assert!($view($register)[$i].has_same_bits({ $($lane)+ }), "lane {}", $i);
                        }
                    }
                }
            )+
        }
    };
}

promise_memory! {
    __m256i as i64x4: [i64; 4], _mm256_loadu_epi64, _mm256_storeu_epi64, _mm256_set1_epi64x
    __m256i as u64x4: [u64; 4], _mm256_loadu_epu64, _mm256_storeu_epu64, _mm256_set1_epu64
    __m256i as i32x8: [i32; 8], _mm256_loadu_epi32, _mm256_storeu_epi32, _mm256_set1_epi32
    __m256i as u32x8: [u32; 8], _mm256_loadu_epu32, _mm256_storeu_epu32, _mm256_set1_epu32
    __m256i as u8x32: [u8; 32], _mm256_loadu_epu8, _mm256_storeu_epu8, _mm256_set1_epu8
    __m256d as f64x4: [f64; 4], _mm256_loadu_pd, _mm256_storeu_pd, _mm256_set1_pd
    __m256 as f32x8: [f32; 8], _mm256_loadu_ps, _mm256_storeu_ps, _mm256_set1_ps
}

verus! {

/// The lane that the last three bits of `position` say.
pub open spec fn find_lane(lanes: [u32; 8], position: u32) -> u32 {
    lanes[position as int % 8]
}

/// The bits of `marks`, with the least significant one first.
pub open spec fn split_bits(marks: u32) -> Seq<bool> {
    Seq::new(32, |i: int| (marks >> i as u32) & 1 == 1)
}

/// The number that eight bytes are, the least significant one of which comes first.
pub open spec fn find_u64(bytes: [u8; 32], i: int) -> u64 {
    number_of(bytes@.subrange(8 * i, 8 * i + 8)) as u64
}

/// The number that four bytes are, the least significant one of which comes first.
pub open spec fn find_u32(bytes: [u8; 32], i: int) -> u32 {
    number_of(bytes@.subrange(4 * i, 4 * i + 4)) as u32
}

} // verus!
#[cfg(test)]
fn find_lane(lanes: [u32; 8], position: u32) -> u32 {
    lanes[position as usize % 8]
}

#[cfg(test)]
fn split_bits(marks: u32) -> [bool; 32] {
    std::array::from_fn(|i| (marks >> i) & 1 == 1)
}

#[cfg(test)]
fn find_u64(bytes: [u8; 32], i: usize) -> u64 {
    u64::from_le_bytes(*bytes[8 * i..].first_chunk().unwrap())
}

#[cfg(test)]
fn find_u32(bytes: [u8; 32], i: usize) -> u32 {
    u32::from_le_bytes(*bytes[4 * i..].first_chunk().unwrap())
}

promise_views! {
    fn i64_has_bits_of_u64(register: __m256i): i64x4[i < 4] = {
        u64x4(register)[i] as i64
    }
    fn u64_has_bits_of_i64(register: __m256i): u64x4[i < 4] = {
        i64x4(register)[i] as u64
    }
    fn i32_has_bits_of_u32(register: __m256i): i32x8[i < 8] = {
        u32x8(register)[i] as i32
    }
    fn u32_has_bits_of_i32(register: __m256i): u32x8[i < 8] = {
        i32x8(register)[i] as u32
    }
    /// The less significant half of a number comes first.
    fn u32_has_bits_of_u64(register: __m256i): u32x8[i < 8] = {
        if i % 2 == 0 {
            u64x4(register)[i / 2] as u32
        } else {
            (u64x4(register)[i / 2] >> 32) as u32
        }
    }
    /// The least significant byte of a number comes first.
    fn u64_has_bits_of_u8(register: __m256i): u64x4[i < 4] = {
        find_u64(u8x32(register), i)
    }
    /// The least significant byte of a number comes first.
    fn u32_has_bits_of_u8(register: __m256i): u32x8[i < 8] = {
        find_u32(u8x32(register), i)
    }
}

promise_lanes! {
    /// All bits of a lane are set where `left` is the same as `right`.
    fn _mm256_cmpeq_epi64(left: __m256i, right: __m256i) -> __m256i: u64x4[i < 4] = {
        if i64x4(left)[i] == i64x4(right)[i] { u64::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is larger than `right`.
    fn _mm256_cmpgt_epi64(left: __m256i, right: __m256i) -> __m256i: u64x4[i < 4] = {
        if i64x4(left)[i] > i64x4(right)[i] { u64::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is the same as `right`.
    fn _mm256_cmpeq_epi32(left: __m256i, right: __m256i) -> __m256i: u32x8[i < 8] = {
        if i32x8(left)[i] == i32x8(right)[i] { u32::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is larger than `right`.
    fn _mm256_cmpgt_epi32(left: __m256i, right: __m256i) -> __m256i: u32x8[i < 8] = {
        if i32x8(left)[i] > i32x8(right)[i] { u32::MAX } else { 0 }
    }
    /// All bits of a lane are set where `left` is the same as `right`.
    fn _mm256_cmpeq_epi8(left: __m256i, right: __m256i) -> __m256i: u8x32[i < 32] = {
        if u8x32(left)[i] == u8x32(right)[i] { u8::MAX } else { 0 }
    }
    /// All bits of a lane are set where both are the same number.
    fn _mm256_cmpeq_pd(left: __m256d, right: __m256d) -> __m256i: u64x4[i < 4] = {
        if is_same_number(f64x4(left)[i], f64x4(right)[i]) { u64::MAX } else { 0 }
    } by {
        arch::_mm256_castpd_si256(arch::_mm256_cmp_pd::<{ arch::_CMP_EQ_OQ }>(left, right))
    }
    /// All bits of a lane are set where `left` is the larger number.
    fn _mm256_cmpgt_pd(left: __m256d, right: __m256d) -> __m256i: u64x4[i < 4] = {
        if is_larger_number(f64x4(left)[i], f64x4(right)[i]) { u64::MAX } else { 0 }
    } by {
        arch::_mm256_castpd_si256(arch::_mm256_cmp_pd::<{ arch::_CMP_GT_OQ }>(left, right))
    }
    /// All bits of a lane are set where `left` is the larger number or the same.
    fn _mm256_cmpge_pd(left: __m256d, right: __m256d) -> __m256i: u64x4[i < 4] = {
        if is_larger_number(f64x4(left)[i], f64x4(right)[i])
            || is_same_number(f64x4(left)[i], f64x4(right)[i])
        {
            u64::MAX
        } else {
            0
        }
    } by {
        arch::_mm256_castpd_si256(arch::_mm256_cmp_pd::<{ arch::_CMP_GE_OQ }>(left, right))
    }
    /// The bits that both have.
    fn _mm256_and_epi64(left: __m256i, right: __m256i) -> __m256i: u64x4[i < 4] = {
        u64x4(left)[i] & u64x4(right)[i]
    } by {
        arch::_mm256_and_si256(left, right)
    }
    /// The bits that one of them has.
    fn _mm256_or_epi64(left: __m256i, right: __m256i) -> __m256i: u64x4[i < 4] = {
        u64x4(left)[i] | u64x4(right)[i]
    } by {
        arch::_mm256_or_si256(left, right)
    }
    /// The bits that only one of them has.
    fn _mm256_xor_epi64(left: __m256i, right: __m256i) -> __m256i: u64x4[i < 4] = {
        u64x4(left)[i] ^ u64x4(right)[i]
    } by {
        arch::_mm256_xor_si256(left, right)
    }
    /// The bits of `right` that `left` does not have.
    fn _mm256_andnot_epi64(left: __m256i, right: __m256i) -> __m256i: u64x4[i < 4] = {
        !u64x4(left)[i] & u64x4(right)[i]
    } by {
        arch::_mm256_andnot_si256(left, right)
    }
    /// The bits that both have.
    fn _mm256_and_epi32(left: __m256i, right: __m256i) -> __m256i: u32x8[i < 8] = {
        u32x8(left)[i] & u32x8(right)[i]
    } by {
        arch::_mm256_and_si256(left, right)
    }
    /// The bits that one of them has.
    fn _mm256_or_epi32(left: __m256i, right: __m256i) -> __m256i: u32x8[i < 8] = {
        u32x8(left)[i] | u32x8(right)[i]
    } by {
        arch::_mm256_or_si256(left, right)
    }
    /// The bits that only one of them has.
    fn _mm256_xor_epi32(left: __m256i, right: __m256i) -> __m256i: u32x8[i < 8] = {
        u32x8(left)[i] ^ u32x8(right)[i]
    } by {
        arch::_mm256_xor_si256(left, right)
    }
    /// The bits of `right` that `left` does not have.
    fn _mm256_andnot_epi32(left: __m256i, right: __m256i) -> __m256i: u32x8[i < 8] = {
        !u32x8(left)[i] & u32x8(right)[i]
    } by {
        arch::_mm256_andnot_si256(left, right)
    }
    /// The bits that both have.
    fn _mm256_and_epi8(left: __m256i, right: __m256i) -> __m256i: u8x32[i < 32] = {
        u8x32(left)[i] & u8x32(right)[i]
    } by {
        arch::_mm256_and_si256(left, right)
    }
    /// The bits that one of them has.
    fn _mm256_or_epi8(left: __m256i, right: __m256i) -> __m256i: u8x32[i < 32] = {
        u8x32(left)[i] | u8x32(right)[i]
    } by {
        arch::_mm256_or_si256(left, right)
    }
    /// The bits that only one of them has.
    fn _mm256_xor_epi8(left: __m256i, right: __m256i) -> __m256i: u8x32[i < 32] = {
        u8x32(left)[i] ^ u8x32(right)[i]
    } by {
        arch::_mm256_xor_si256(left, right)
    }
    /// The bits of `right` that `left` does not have.
    fn _mm256_andnot_epi8(left: __m256i, right: __m256i) -> __m256i: u8x32[i < 32] = {
        !u8x32(left)[i] & u8x32(right)[i]
    } by {
        arch::_mm256_andnot_si256(left, right)
    }
    /// Adds, and drops the bits that are too many.
    fn _mm256_add_epi64(left: __m256i, right: __m256i) -> __m256i: i64x4[i < 4] = {
        i64x4(left)[i].wrapping_add(i64x4(right)[i])
    }
    /// Subtracts, and drops the bits that are too many.
    fn _mm256_sub_epi64(left: __m256i, right: __m256i) -> __m256i: i64x4[i < 4] = {
        i64x4(left)[i].wrapping_sub(i64x4(right)[i])
    }
    /// Adds, and drops the bits that are too many.
    fn _mm256_add_epu64(left: __m256i, right: __m256i) -> __m256i: u64x4[i < 4] = {
        u64x4(left)[i].wrapping_add(u64x4(right)[i])
    } by {
        arch::_mm256_add_epi64(left, right)
    }
    /// Subtracts, and drops the bits that are too many.
    fn _mm256_sub_epu64(left: __m256i, right: __m256i) -> __m256i: u64x4[i < 4] = {
        u64x4(left)[i].wrapping_sub(u64x4(right)[i])
    } by {
        arch::_mm256_sub_epi64(left, right)
    }
    /// Adds, and drops the bits that are too many.
    fn _mm256_add_epi32(left: __m256i, right: __m256i) -> __m256i: i32x8[i < 8] = {
        i32x8(left)[i].wrapping_add(i32x8(right)[i])
    }
    /// Subtracts, and drops the bits that are too many.
    fn _mm256_sub_epi32(left: __m256i, right: __m256i) -> __m256i: i32x8[i < 8] = {
        i32x8(left)[i].wrapping_sub(i32x8(right)[i])
    }
    /// Adds, and drops the bits that are too many.
    fn _mm256_add_epu32(left: __m256i, right: __m256i) -> __m256i: u32x8[i < 8] = {
        u32x8(left)[i].wrapping_add(u32x8(right)[i])
    } by {
        arch::_mm256_add_epi32(left, right)
    }
    /// Subtracts, and drops the bits that are too many.
    fn _mm256_sub_epu32(left: __m256i, right: __m256i) -> __m256i: u32x8[i < 8] = {
        u32x8(left)[i].wrapping_sub(u32x8(right)[i])
    } by {
        arch::_mm256_sub_epi32(left, right)
    }
    /// Adds, and drops the bits that are too many.
    fn _mm256_add_epu8(left: __m256i, right: __m256i) -> __m256i: u8x32[i < 32] = {
        u8x32(left)[i].wrapping_add(u8x32(right)[i])
    } by {
        arch::_mm256_add_epi8(left, right)
    }
    /// Subtracts, and drops the bits that are too many.
    fn _mm256_sub_epu8(left: __m256i, right: __m256i) -> __m256i: u8x32[i < 32] = {
        u8x32(left)[i].wrapping_sub(u8x32(right)[i])
    } by {
        arch::_mm256_sub_epi8(left, right)
    }
    /// The sum of both, as `sql::float` has it.
    fn _mm256_add_pd(left: __m256d, right: __m256d) -> __m256d: f64x4[i < 4] = {
        add_floats(f64x4(left)[i], f64x4(right)[i])
    }
    /// The difference of both, as `sql::float` has it.
    fn _mm256_sub_pd(left: __m256d, right: __m256d) -> __m256d: f64x4[i < 4] = {
        subtract_floats(f64x4(left)[i], f64x4(right)[i])
    }
    /// The product of both, as `sql::float` has it.
    fn _mm256_mul_pd(left: __m256d, right: __m256d) -> __m256d: f64x4[i < 4] = {
        multiply_floats(f64x4(left)[i], f64x4(right)[i])
    }
    /// The quotient of both, as `sql::float` has it.
    fn _mm256_div_pd(left: __m256d, right: __m256d) -> __m256d: f64x4[i < 4] = {
        divide_floats(f64x4(left)[i], f64x4(right)[i])
    }
    /// The lanes of `chosen` where the first bit of the lane of `marks` is set, and those
    /// of `other` elsewhere.
    fn _mm256_blendv_pd(
        other: __m256d,
        chosen: __m256d,
        marks: __m256i,
    ) -> __m256d: f64x4[i < 4] = {
        if u64x4(marks)[i] >> 63 == 1 { f64x4(chosen)[i] } else { f64x4(other)[i] }
    } by {
        arch::_mm256_blendv_pd(other, chosen, arch::_mm256_castsi256_pd(marks))
    }
    /// The lanes of `chosen` where the first bit of the lane of `marks` is set, and those
    /// of `other` elsewhere.
    fn _mm256_blendv_epi64(
        other: __m256i,
        chosen: __m256i,
        marks: __m256i,
    ) -> __m256i: u64x4[i < 4] = {
        if u64x4(marks)[i] >> 63 == 1 { u64x4(chosen)[i] } else { u64x4(other)[i] }
    } by {
        arch::_mm256_castpd_si256(
            arch::_mm256_blendv_pd(
                arch::_mm256_castsi256_pd(other),
                arch::_mm256_castsi256_pd(chosen),
                arch::_mm256_castsi256_pd(marks),
            ),
        )
    }
    /// The bits of each float.
    fn _mm256_castpd_si256(value: __m256d) -> __m256i: u64x4[i < 4] = {
        f64x4(value)[i].to_bits()
    }
    /// The floats that have these bits.
    fn _mm256_castsi256_pd(value: __m256i) -> __m256d: f64x4[i < 4] = {
        f64::from_bits(u64x4(value)[i])
    }
    /// The lanes of `value` at the positions in `positions`, of which only the last three
    /// bits count.
    fn _mm256_permutevar8x32_epi32(value: __m256i, positions: __m256i) -> __m256i: u32x8[i < 8] = {
        find_lane(u32x8(value), u32x8(positions)[i])
    }
    /// The first four lanes, as larger numbers.
    fn _mm256_cvtepi32_epi64_low(value: __m256i) -> __m256i: i64x4[i < 4] = {
        i32x8(value)[i] as i64
    } by {
        arch::_mm256_cvtepi32_epi64(arch::_mm256_castsi256_si128(value))
    }
    /// The last four lanes, as larger numbers.
    fn _mm256_cvtepi32_epi64_high(value: __m256i) -> __m256i: i64x4[i < 4] = {
        i32x8(value)[i + 4] as i64
    } by {
        arch::_mm256_cvtepi32_epi64(arch::_mm256_extracti128_si256::<1>(value))
    }
    /// The first four lanes, as larger numbers.
    fn _mm256_cvtepu32_epi64_low(value: __m256i) -> __m256i: u64x4[i < 4] = {
        u32x8(value)[i] as u64
    } by {
        arch::_mm256_cvtepu32_epi64(arch::_mm256_castsi256_si128(value))
    }
    /// The last four lanes, as larger numbers.
    fn _mm256_cvtepu32_epi64_high(value: __m256i) -> __m256i: u64x4[i < 4] = {
        u32x8(value)[i + 4] as u64
    } by {
        arch::_mm256_cvtepu32_epi64(arch::_mm256_extracti128_si256::<1>(value))
    }
    /// The first four lanes, as larger floats.
    fn _mm256_cvtps_pd_low(value: __m256) -> __m256d: f64x4[i < 4] = {
        widen_float(f32x8(value)[i])
    } by {
        arch::_mm256_cvtps_pd(arch::_mm256_castps256_ps128(value))
    }
    /// The last four lanes, as larger floats.
    fn _mm256_cvtps_pd_high(value: __m256) -> __m256d: f64x4[i < 4] = {
        widen_float(f32x8(value)[i + 4])
    } by {
        arch::_mm256_cvtps_pd(arch::_mm256_extractf128_ps::<1>(value))
    }
    /// The first bit of each lane, the one of the first lane as the least significant bit.
    fn _mm256_movemask_epi64(marks: __m256i) -> u32: split_bits[i < 32] = {
        i < 4 && u64x4(marks)[i] >> 63 == 1
    } by {
        arch::_mm256_movemask_pd(arch::_mm256_castsi256_pd(marks)) as u32
    }
    /// The first bit of each lane, the one of the first lane as the least significant bit.
    fn _mm256_movemask_epi32(marks: __m256i) -> u32: split_bits[i < 32] = {
        i < 8 && u32x8(marks)[i] >> 31 == 1
    } by {
        arch::_mm256_movemask_ps(arch::_mm256_castsi256_ps(marks)) as u32
    }
    /// The first bit of each lane, the one of the first lane as the least significant bit.
    fn _mm256_movemask_epi8(marks: __m256i) -> u32: split_bits[i < 32] = {
        u8x32(marks)[i] >> 7 == 1
    } by {
        arch::_mm256_movemask_epi8(marks) as u32
    }
}

promise_shifts! {
    /// Divided by `2^BITS`, and rounded down.
    fn _mm256_srli_epi64(value: __m256i) -> __m256i: u64x4[i < 4] = {
        u64x4(value)[i] >> BITS
    } for BITS in [1, 32, 63] < 64
    /// Divided by `2^BITS`, and rounded down.
    fn _mm256_srli_epi32(value: __m256i) -> __m256i: u32x8[i < 8] = {
        u32x8(value)[i] >> BITS
    } for BITS in [1, 16, 31] < 32
    /// Divided by `2^BITS`, and rounded down.
    fn _mm256_srai_epi32(value: __m256i) -> __m256i: i32x8[i < 8] = {
        i32x8(value)[i] >> BITS
    } for BITS in [1, 16, 31] < 32
    /// The bits moved up, without those that are too many.
    fn _mm256_slli_epi64(value: __m256i) -> __m256i: u64x4[i < 4] = {
        u64x4(value)[i] << BITS
    } for BITS in [1, 32, 63] < 64
    /// The bits moved up, without those that are too many.
    fn _mm256_slli_epi32(value: __m256i) -> __m256i: u32x8[i < 8] = {
        u32x8(value)[i] << BITS
    } for BITS in [1, 16, 31] < 32
}
