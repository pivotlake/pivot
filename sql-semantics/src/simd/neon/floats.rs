//! Instructions that calculate with floats, and those that round them or turn them into other
//! numbers.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::instructions::ExactNumber;
#[cfg(any(test, verus_only))]
use crate::sql::float::*;
#[cfg(test)]
use crate::sql::float::{round_to_float as nearest_float, round_to_single as nearest_single};
#[cfg(any(test, verus_only))]
use crate::sql::float_order::{is_larger_number, is_same_number};

promise_float_functions! {
    float64x2_t as f64x2[2]:
        vaddq_f64(left, right) is add_floats(left, right),
        vsubq_f64(left, right) is subtract_floats(left, right),
        vmulq_f64(left, right) is multiply_floats(left, right),
        vdivq_f64(left, right) is divide_floats(left, right),
        vsqrtq_f64(value) is find_float_square_root(value),
        vnegq_f64(value) is negate_float(value),
        vrndq_f64(value) is truncate_float(value),
        vrndmq_f64(value) is round_float_down(value),
        vrndpq_f64(value) is round_float_up(value),
        vrndaq_f64(value) is round_float(value),
        vrndnq_f64(value) is round_float_to_even(value);
    float32x4_t as f32x4[4]:
        vaddq_f32(left, right) is add_singles(left, right),
        vsubq_f32(left, right) is subtract_singles(left, right),
        vmulq_f32(left, right) is multiply_singles(left, right),
        vdivq_f32(left, right) is divide_singles(left, right),
        vsqrtq_f32(value) is find_single_square_root(value),
        vnegq_f32(value) is negate_single(value),
        vrndq_f32(value) is truncate_single(value),
        vrndmq_f32(value) is round_single_down(value),
        vrndpq_f32(value) is round_single_up(value),
        vrndaq_f32(value) is round_single(value),
        vrndnq_f32(value) is round_single_to_even(value);
}

macro_rules! promise_other_float_calculations {
    ($(
        $type:ident as $view:ident: [$lane:ident, $bits:ident; $count:literal = 2 * $half:literal]
            $(through $widen:ident)?:
            $magnitude:ident, $smaller:ident, $larger:ident,
            $add_product:ident, $subtract_product:ident of $calculate:ident and $negate:ident,
            $add_neighbors:ident by $add:ident;
    )+) => {
        promise_lanes! { $(
            /// The number without its sign.
            fn $magnitude(value: $type) -> $type: $view[i < $count] = {
                $lane::from_bits($view(value)[i].to_bits() & $bits::MAX >> 1)
            }
            /// The smaller one of both, if both are numbers. `-0.0` is smaller than `0.0`.
            fn $smaller(left: $type, right: $type) -> $type: $view[i < $count] = {
                let (left, right) = ($view(left)[i], $view(right)[i]);
                if is_larger_number($($widen)?(right), $($widen)?(left)) {
                    left
                } else if is_larger_number($($widen)?(left), $($widen)?(right)) {
                    right
                } else {
                    $lane::from_bits(left.to_bits() | right.to_bits())
                }
            } if {
                is_same_number($($widen)?($view(left)[i]), $($widen)?($view(left)[i]))
                    && is_same_number($($widen)?($view(right)[i]), $($widen)?($view(right)[i]))
            }
            /// The larger one of both, if both are numbers. `0.0` is larger than `-0.0`.
            fn $larger(left: $type, right: $type) -> $type: $view[i < $count] = {
                let (left, right) = ($view(left)[i], $view(right)[i]);
                if is_larger_number($($widen)?(left), $($widen)?(right)) {
                    left
                } else if is_larger_number($($widen)?(right), $($widen)?(left)) {
                    right
                } else {
                    $lane::from_bits(left.to_bits() & right.to_bits())
                }
            } if {
                is_same_number($($widen)?($view(left)[i]), $($widen)?($view(left)[i]))
                    && is_same_number($($widen)?($view(right)[i]), $($widen)?($view(right)[i]))
            }
            /// `other + left * right`, rounded to a float only once. Not promised if both `left`
            /// and `right` are NaN.
            fn $add_product(
                other: $type,
                left: $type,
                right: $type,
            ) -> $type: $view[i < $count] = {
                $calculate($view(left)[i], $view(right)[i], $view(other)[i])
            } if {
                is_same_number($($widen)?($view(left)[i]), $($widen)?($view(left)[i]))
                    || is_same_number($($widen)?($view(right)[i]), $($widen)?($view(right)[i]))
            }
            /// `other - left * right`, rounded to a float only once. Not promised if `left` or
            /// `right` is NaN.
            fn $subtract_product(
                other: $type,
                left: $type,
                right: $type,
            ) -> $type: $view[i < $count] = {
                $calculate($negate($view(left)[i]), $view(right)[i], $view(other)[i])
            } if {
                is_same_number($($widen)?($view(left)[i]), $($widen)?($view(left)[i]))
                    && is_same_number($($widen)?($view(right)[i]), $($widen)?($view(right)[i]))
            }
            /// The sums of two lanes next to each other, first those of `left`.
            fn $add_neighbors(left: $type, right: $type) -> $type: $view[i < $count] = {
                if i < $half {
                    $add($view(left)[2 * i], $view(left)[2 * i + 1])
                } else {
                    $add($view(right)[2 * (i - $half)], $view(right)[2 * (i - $half) + 1])
                }
            }
        )+ }
    };
}

promise_other_float_calculations! {
    float64x2_t as f64x2: [f64, u64; 2 = 2 * 1]:
        vabsq_f64, vminq_f64, vmaxq_f64, vfmaq_f64, vfmsq_f64 of multiply_and_add_floats and negate_float,
        vpaddq_f64 by add_floats;
    float32x4_t as f32x4: [f32, u32; 4 = 2 * 2] through widen_float:
        vabsq_f32, vminq_f32, vmaxq_f32, vfmaq_f32, vfmsq_f32 of multiply_and_add_singles and negate_single,
        vpaddq_f32 by add_singles;
}

/// Instructions that turn floats into integers. The one without `after` drops the digits after the
/// point, and the others round first. `convert` finds the integer of a float of 64 bits, and
/// `through` makes one of a float of 32.
macro_rules! promise_integers_of_floats {
    ($(
        $type:ident as $view:ident -> $integers:ident as $integer_view:ident:
            [$lane:ident; $count:literal] by $convert:ident:
            $($name:ident $(after $round:ident)? $(through $widen:ident)?),+;
    )+) => {
        promise_lanes! { $($(
            /// The integer of each number. It is the smallest or the largest one that there is if
            /// the number is even smaller or larger, and zero for NaN.
            fn $name(value: $type) -> $integers: $integer_view[i < $count] = {
                let value = $($widen)?($($round)?($view(value)[i]));
                match $convert(value) {
                    Some(whole) => whole,
                    None => if is_larger_number(value, 0.0) {
                        $lane::MAX
                    } else if is_larger_number(0.0, value) {
                        $lane::MIN
                    } else {
                        0
                    },
                }
            }
        )+)+ }
    };
}

promise_integers_of_floats! {
    float64x2_t as f64x2 -> int64x2_t as i64x2: [i64; 2] by convert_to_i64:
        vcvtq_s64_f64, vcvtaq_s64_f64 after round_float, vcvtnq_s64_f64 after round_float_to_even,
        vcvtmq_s64_f64 after round_float_down, vcvtpq_s64_f64 after round_float_up;
    float64x2_t as f64x2 -> uint64x2_t as u64x2: [u64; 2] by convert_to_u64:
        vcvtq_u64_f64, vcvtaq_u64_f64 after round_float, vcvtnq_u64_f64 after round_float_to_even,
        vcvtmq_u64_f64 after round_float_down, vcvtpq_u64_f64 after round_float_up;
    float32x4_t as f32x4 -> int32x4_t as i32x4: [i32; 4] by convert_to_i32:
        vcvtq_s32_f32 through widen_float,
        vcvtaq_s32_f32 after round_single through widen_float,
        vcvtnq_s32_f32 after round_single_to_even through widen_float,
        vcvtmq_s32_f32 after round_single_down through widen_float,
        vcvtpq_s32_f32 after round_single_up through widen_float;
    float32x4_t as f32x4 -> uint32x4_t as u32x4: [u32; 4] by convert_to_u32:
        vcvtq_u32_f32 through widen_float,
        vcvtaq_u32_f32 after round_single through widen_float,
        vcvtnq_u32_f32 after round_single_to_even through widen_float,
        vcvtmq_u32_f32 after round_single_down through widen_float,
        vcvtpq_u32_f32 after round_single_up through widen_float;
}

promise_lanes! {
    /// The float that is closest to each integer.
    fn vcvtq_f64_s64(value: int64x2_t) -> float64x2_t: f64x2[i < 2] = {
        nearest_float(i64x2(value)[i] as ExactNumber)
    }
    /// The float that is closest to each integer.
    fn vcvtq_f64_u64(value: uint64x2_t) -> float64x2_t: f64x2[i < 2] = {
        nearest_float(u64x2(value)[i] as ExactNumber)
    }
    /// The float that is closest to each integer.
    fn vcvtq_f32_s32(value: int32x4_t) -> float32x4_t: f32x4[i < 4] = {
        nearest_single(i32x4(value)[i] as ExactNumber)
    }
    /// The float that is closest to each integer.
    fn vcvtq_f32_u32(value: uint32x4_t) -> float32x4_t: f32x4[i < 4] = {
        nearest_single(u32x4(value)[i] as ExactNumber)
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
    /// The lanes of `low` and then those of `high`, each rounded to a smaller float.
    fn vcvt_both_f32_f64(low: float64x2_t, high: float64x2_t) -> float32x4_t: f32x4[i < 4] = {
        narrow_float(if i < 2 { f64x2(low)[i] } else { f64x2(high)[i - 2] })
    } by {
        arch::vcvt_high_f32_f64(arch::vcvt_f32_f64(low), high)
    }
}
