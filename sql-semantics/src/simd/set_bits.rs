//! `count_ones` counts the bits that `bits::count_set` counts, so it says how many lanes an
//! instruction has packed.

use crate::simd::bits::{bits_of_u8, bits_of_u16, bits_of_u32, bits_of_u64, count_set};
use vstd::bits::nat_count_ones;
use vstd::prelude::*;

macro_rules! prove_counts {
    ($($number:ident: $width:literal, $bits:ident, $count:ident, $without_first:ident, $up_to:ident;)+) => {
        $(verus! {

        pub broadcast proof fn $count(number: $number)
            ensures
                #[trigger] nat_count_ones(number as nat) == count_set($bits(number), $width),
                count_set($bits(number), $width) <= $width,
        {
            $up_to(number, $width);
        }

        proof fn $up_to(number: $number, end: int)
            requires
                0 <= end <= $width,
                end == $width || number >> end as $number == 0,
            ensures
                nat_count_ones(number as nat) == count_set($bits(number), end),
                0 <= count_set($bits(number), end) <= end,
            decreases end,
        {
            if end == 0 {
                assert(number >> 0 == number) by (bit_vector);
                assert(nat_count_ones(0) == 0);
            } else {
                let rest = number >> 1;
                let last = (end - 1) as $number;
                assert(rest == number / 2 && number & 1 == number % 2) by (bit_vector)
                    requires
                        rest == number >> 1,
                ;
                assert(rest >> last == 0) by (bit_vector)
                    requires
                        rest == number >> 1,
                        last < $width,
                        last == $width - 1 || number >> add(last, 1) == 0,
                ;
                $without_first(number, end);
                $up_to(rest, end - 1);
            }
        }

        proof fn $without_first(number: $number, end: int)
            requires
                0 < end <= $width,
            ensures
                count_set($bits(number), end) == number % 2 + count_set($bits(number >> 1), end - 1),
            decreases end,
        {
            assert(number >> 0 == number && number & 1 == number % 2) by (bit_vector);
            if end > 1 {
                $without_first(number, end - 1);
                let place = (end - 2) as $number;
                assert((number >> 1) >> place == number >> add(place, 1)) by (bit_vector)
                    requires
                        place < $width - 1,
                ;
            } else {
                assert(count_set($bits(number), 0) == 0);
            }
        }

        } // verus!
        )+
    };
}

prove_counts! {
    u8: 8, bits_of_u8, count_ones_of_u8, count_without_first_of_u8, count_up_to_of_u8;
    u16: 16, bits_of_u16, count_ones_of_u16, count_without_first_of_u16, count_up_to_of_u16;
    u32: 32, bits_of_u32, count_ones_of_u32, count_without_first_of_u32, count_up_to_of_u32;
    u64: 64, bits_of_u64, count_ones_of_u64, count_without_first_of_u64, count_up_to_of_u64;
}
