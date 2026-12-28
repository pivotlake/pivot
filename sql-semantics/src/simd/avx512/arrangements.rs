//! Instructions that move lanes to other places, and one that compares the lanes of a register
//! with each other.

use super::*;
#[cfg(any(test, verus_only))]
use crate::simd::bits::{are_packed, are_unpacked};
#[cfg(any(test, verus_only))]
use crate::simd::instructions::LaneNumber;

promise_turns! {
    [if has_avx512]
    __m512i as u8x64[64], 16 in a part: _mm512_unpacklo_epi8, _mm512_unpackhi_epi8;
    __m512i as u16x32[32], 8 in a part: _mm512_unpacklo_epi16, _mm512_unpackhi_epi16;
    __m512i as u32x16[16], 4 in a part: _mm512_unpacklo_epi32, _mm512_unpackhi_epi32;
    __m512i as u64x8[8], 2 in a part: _mm512_unpacklo_epi64, _mm512_unpackhi_epi64;
}

promise_bytes_at_positions! {
    [if has_avx512]
    __m512i as u8x64[64]: _mm512_shuffle_epi8;
}

promise_following_bytes! {
    [if has_avx512]
    __m512i as u8x64[64]: _mm512_alignr_epi8 for i32, like [0, 5, 15];
}

macro_rules! promise_lanes_at_positions {
    ($(
        $type:ident as $view:ident[$count:literal] at $positions_view:ident:
            $look_up:ident, $look_up_in_two:ident of $both:literal;
    )+) => {
        promise_lanes! { [if has_avx512] $(
            /// The lanes of `value` at the positions in `positions`, which start over after the
            /// last lane.
            fn $look_up(positions: __m512i, value: $type) -> $type: $view[i < $count] = {
                $view(value)[($positions_view(positions)[i] % $count) as LaneNumber]
            }
            /// The same for two registers. The lanes of `second` come after those of `first`.
            fn $look_up_in_two(
                first: $type,
                positions: __m512i,
                second: $type,
            ) -> $type: $view[i < $count] = {
                let position = ($positions_view(positions)[i] % $both) as LaneNumber;
                if position < $count {
                    $view(first)[position]
                } else {
                    $view(second)[position - $count]
                }
            }
        )+ }
    };
}

promise_lanes_at_positions! {
    __m512i as u8x64[64] at u8x64: _mm512_permutexvar_epi8, _mm512_permutex2var_epi8 of 128;
    __m512i as u16x32[32] at u16x32: _mm512_permutexvar_epi16, _mm512_permutex2var_epi16 of 64;
    __m512i as u32x16[16] at u32x16: _mm512_permutexvar_epi32, _mm512_permutex2var_epi32 of 32;
    __m512i as u64x8[8] at u64x8: _mm512_permutexvar_epi64, _mm512_permutex2var_epi64 of 16;
    __m512 as f32x16[16] at u32x16: _mm512_permutexvar_ps, _mm512_permutex2var_ps of 32;
    __m512d as f64x8[8] at u64x8: _mm512_permutexvar_pd, _mm512_permutex2var_pd of 16;
}

macro_rules! promise_following_lanes {
    ($($type:ident as $view:ident[$count:literal]: $following:ident, like [$($tested:literal),+];)+) => {
        promise_constants! { [if has_avx512] $(
            /// The lanes from number `FIRST` on, where those of `next` come after those of `value`.
            fn $following(next: $type, value: $type) -> $type: $view[i < $count] = {
                if i + (FIRST as LaneNumber) < $count {
                    $view(value)[i + (FIRST as LaneNumber)]
                } else {
                    $view(next)[i + (FIRST as LaneNumber) - $count]
                }
            } for FIRST: i32 in 0..$count, like [$($tested),+]
        )+ }
    };
}

promise_following_lanes! {
    __m512i as u32x16[16]: _mm512_alignr_epi32, like [0, 1, 7, 15];
    __m512i as u64x8[8]: _mm512_alignr_epi64, like [0, 1, 7];
}

macro_rules! promise_packed_lanes {
    ($(
        $marks:ident as $bits:ident, $type:ident as $view:ident[$count:literal], or $rest:literal:
            $pack:ident, $unpack:ident;
    )+) => {
        $(
        declare_instruction! {
            /// Moves the lanes that are marked next to each other, to the start. The others are 0.
            fn $pack [] (marks: $marks, value: $type) -> (packed: $type)
            requires [has_avx512(),] []
            ensures [are_packed($view(packed)@, $view(value)@, $bits(marks), $rest),]
            { arch::$pack(marks, value) }
        }

        declare_instruction! {
            /// Moves the lanes, from the first one on, to where `marks` has a bit set. The others
            /// are 0.
            fn $unpack [] (marks: $marks, packed: $type) -> (value: $type)
            requires [has_avx512(),] []
            ensures [are_unpacked($view(value)@, $view(packed)@, $bits(marks), $rest),]
            { arch::$unpack(marks, packed) }
        }

        #[cfg(test)]
        mod $pack {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random};

            #[test]
            fn keeps_its_promise() {
                if !has_avx512() {
                    return;
                }
                let mut random = Random::new();
                for _ in 0..ROUNDS {
                    let marks: $marks = random.create_register();
                    let value: $type = random.create_register();
                    let lanes = $view(value);

                    let packed = $view(super::$pack(marks, value));
                    let unpacked = $view($unpack(marks, value));

                    assert!(are_packed(packed, lanes, $bits(marks), $rest));
                    assert!(are_unpacked(unpacked, lanes, $bits(marks), $rest));
                }
            }
        }
        )+
    };
}

promise_packed_lanes! {
    u64 as bits_of_u64, __m512i as u8x64[64], or 0:
        _mm512_maskz_compress_epi8, _mm512_maskz_expand_epi8;
    u32 as bits_of_u32, __m512i as u16x32[32], or 0:
        _mm512_maskz_compress_epi16, _mm512_maskz_expand_epi16;
    u16 as bits_of_u16, __m512i as u32x16[16], or 0:
        _mm512_maskz_compress_epi32, _mm512_maskz_expand_epi32;
    u8 as bits_of_u8, __m512i as u64x8[8], or 0:
        _mm512_maskz_compress_epi64, _mm512_maskz_expand_epi64;
    u16 as bits_of_u16, __m512 as f32x16[16], or 0.0:
        _mm512_maskz_compress_ps, _mm512_maskz_expand_ps;
    u8 as bits_of_u8, __m512d as f64x8[8], or 0.0: _mm512_maskz_compress_pd, _mm512_maskz_expand_pd;
}

macro_rules! promise_repeated_lanes {
    ($($view:ident[$count:literal], $bits:ident[$width:literal]: $find:ident;)+) => {
        $(
        declare_instruction! {
            /// Sets the bit `j` of the lane `i` if the lane `j` comes before `i` and is the same.
            fn $find [] (value: __m512i) -> (result: __m512i)
            requires [has_avx512(),] []
            ensures [
                forall|i: int, j: int|
                    0 <= i < $count && 0 <= j < $width ==> #[trigger] $bits($view(result)[i])[j]
                        == (j < i && $view(value)[j] == $view(value)[i]),
            ]
            { arch::$find(value) }
        }

        #[cfg(test)]
        mod $find {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random};

            #[test]
            fn keeps_its_promise() {
                if !has_avx512() {
                    return;
                }
                let mut random = Random::new();
                for _ in 0..ROUNDS {
                    let value: __m512i = random.create_register();
                    let result = $view(super::$find(value));
                    let lanes = $view(value);
                    for i in 0..$count {
                        let promised = std::array::from_fn(|j| j < i && lanes[j] == lanes[i]);
                        assert_eq!($bits(result[i]), promised, "lane {}", i);
                    }
                }
            }
        }
        )+
    };
}

promise_repeated_lanes! {
    u32x16[16], bits_of_u32[32]: _mm512_conflict_epi32;
    u64x8[8], bits_of_u64[64]: _mm512_conflict_epi64;
}
