//! Tables of the instructions that x86_64 has for registers of 32 and of 64 bytes.

/// Instructions that find the smaller or the larger float. `through` is the function that makes a
/// float of 64 bits of one of 32.
macro_rules! promise_float_extremes {
    ($([if $available:ident])? $(
        $type:ident as $view:ident[$count:literal] $(through $widen:ident)?:
            $smaller:ident, $larger:ident;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// `left` if it is the smaller number, and `right` otherwise, also if one is NaN.
            fn $smaller(left: $type, right: $type) -> $type: $view[i < $count] = {
                let (left, right) = ($view(left)[i], $view(right)[i]);
                if is_larger_number($($widen)?(right), $($widen)?(left)) { left } else { right }
            }
            /// `left` if it is the larger number, and `right` otherwise, also if one is NaN.
            fn $larger(left: $type, right: $type) -> $type: $view[i < $count] = {
                let (left, right) = ($view(left)[i], $view(right)[i]);
                if is_larger_number($($widen)?(left), $($widen)?(right)) { left } else { right }
            }
        )+ }
    };
}

/// Instructions that multiply and add, but round only once. Nothing is promised if two inputs are
/// NaN, or one that has its sign changed: which NaN these return is not certain.
macro_rules! promise_products_with_sums {
    ($([if $available:ident])? $(
        $type:ident as $view:ident[$count:literal] $(through $widen:ident)?
            by $calculate:ident and $negate:ident:
            $add:ident, $subtract:ident, $add_negated:ident, $subtract_negated:ident;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// `left * right + other`, if at least two of them are numbers.
            fn $add(left: $type, right: $type, other: $type) -> $type: $view[i < $count] = {
                $calculate($view(left)[i], $view(right)[i], $view(other)[i])
            } if {
                let left_is_number = is_same_number($($widen)?($view(left)[i]), $($widen)?($view(left)[i]));
                let right_is_number = is_same_number($($widen)?($view(right)[i]), $($widen)?($view(right)[i]));
                let other_is_number = is_same_number($($widen)?($view(other)[i]), $($widen)?($view(other)[i]));
                left_is_number && right_is_number || left_is_number && other_is_number
                    || right_is_number && other_is_number
            }
            /// `left * right - other`, if `other` and one more are numbers.
            fn $subtract(left: $type, right: $type, other: $type) -> $type: $view[i < $count] = {
                $calculate($view(left)[i], $view(right)[i], $negate($view(other)[i]))
            } if {
                is_same_number($($widen)?($view(other)[i]), $($widen)?($view(other)[i]))
                    && (is_same_number($($widen)?($view(left)[i]), $($widen)?($view(left)[i]))
                        || is_same_number($($widen)?($view(right)[i]), $($widen)?($view(right)[i])))
            }
            /// `-left * right + other`, if `left` and one more are numbers.
            fn $add_negated(
                left: $type,
                right: $type,
                other: $type,
            ) -> $type: $view[i < $count] = {
                $calculate($negate($view(left)[i]), $view(right)[i], $view(other)[i])
            } if {
                is_same_number($($widen)?($view(left)[i]), $($widen)?($view(left)[i]))
                    && (is_same_number($($widen)?($view(right)[i]), $($widen)?($view(right)[i]))
                        || is_same_number($($widen)?($view(other)[i]), $($widen)?($view(other)[i])))
            }
            /// `-left * right - other`, if `left` and `other` are numbers.
            fn $subtract_negated(
                left: $type,
                right: $type,
                other: $type,
            ) -> $type: $view[i < $count] = {
                $calculate($negate($view(left)[i]), $view(right)[i], $negate($view(other)[i]))
            } if {
                is_same_number($($widen)?($view(left)[i]), $($widen)?($view(left)[i]))
                    && is_same_number($($widen)?($view(other)[i]), $($widen)?($view(other)[i]))
            }
        )+ }
    };
}

/// Instructions that turn floats into integers. The one without `after` drops the digits after the
/// point, and the others round first. `convert` finds the integer of a float of 64 bits, and
/// `through` makes one of a float of 32.
macro_rules! promise_integers_of_floats {
    ($([if $available:ident])? $(
        $type:ident as $view:ident -> $integers:ident as $integer_view:ident:
            [$lane:ident; $count:literal] by $convert:ident or $outside:ident:
            $($name:ident $(after $round:ident)? $(through $widen:ident)?),+;
    )+) => {
        promise_lanes! { $([if $available])? $($(
            /// The integer of each number. All that have none become the same integer: the
            /// smallest one if integers can be below zero, and the largest one otherwise.
            fn $name(value: $type) -> $integers: $integer_view[i < $count] = {
                match $convert($($widen)?($($round)?($view(value)[i]))) {
                    Some(whole) => whole,
                    None => $lane::$outside,
                }
            }
        )+)+ }
    };
}

/// Instructions that keep the bits which another register does not have.
macro_rules! promise_cleared_bits {
    ($([if $available:ident])? $(
        $type:ident as $view:ident[$count:literal]: $clear:ident $(by $arch_clear:ident)?;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// The bits of `right` that `left` does not have.
            fn $clear(left: $type, right: $type) -> $type: $view[i < $count] = {
                !$view(left)[i] & $view(right)[i]
            } $(by { arch::$arch_clear(left, right) })?
        )+ }
    };
}

/// Instructions that move the bits of each lane by its own number of places.
macro_rules! promise_moved_bits {
    ($([if $available:ident])? $(
        $type:ident as $view:ident[$count:literal]: $up:ident, $down:ident < $width:literal;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// Moves the bits of each lane up. Those that are too many are dropped.
            fn $up(value: $type, places: $type) -> $type: $view[i < $count] = {
                if $view(places)[i] < $width { $view(value)[i] << $view(places)[i] } else { 0 }
            }
            /// Moves the bits of each lane down. Those that are too many are dropped.
            fn $down(value: $type, places: $type) -> $type: $view[i < $count] = {
                if $view(places)[i] < $width { $view(value)[i] >> $view(places)[i] } else { 0 }
            }
        )+ }
    };
}

/// The same for numbers with a sign.
macro_rules! promise_signed_moved_bits {
    ($([if $available:ident])? $(
        $type:ident as $view:ident[$count:literal]:
            $down:ident by $places_view:ident < $width:literal;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// Divides each lane by a power of two, and rounds down.
            fn $down(value: $type, places: $type) -> $type: $view[i < $count] = {
                $view(value)[i] >> $places_view(places)[i]
            } if { $places_view(places)[i] < $width }
        )+ }
    };
}

/// Instructions whose result has lanes twice as wide.
macro_rules! promise_wide_products {
    ($([if $available:ident])? $(
        $type:ident as $view:ident -> $wide_view:ident:
            [$lane:ident; $count:literal]: $multiply:ident;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// The products of the lanes with an even number, which always fit.
            fn $multiply(left: $type, right: $type) -> $type: $wide_view[i < $count] = {
                ($view(left)[2 * i] as $lane * $view(right)[2 * i] as $lane) as $lane
            }
        )+ }
    };
}

/// Instructions that return the upper half of each product.
macro_rules! promise_upper_products {
    ($([if $available:ident])? $(
        $type:ident as $view:ident: [$lane:ident; $count:literal] in $wide:ident: $multiply:ident;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// The upper 16 of the 32 bits of each product.
            fn $multiply(left: $type, right: $type) -> $type: $view[i < $count] = {
                (($view(left)[i] as $wide * $view(right)[i] as $wide) as $wide >> 16) as $lane
            }
        )+ }
    };
}

/// Instructions that add up several lanes next to each other.
macro_rules! promise_sums_of_parts {
    (
        $([if $available:ident])?
        $type:ident, $i32:ident[$i32_count:literal] and $i16:ident[$i16_count:literal] and $u8:ident and $i8:ident:
            $pairs:ident, $byte_pairs:ident;
        $sum_type:ident, $u64:ident[$u64_count:literal] of $byte:ident: $distances:ident;
    ) => {
        promise_lanes! { $([if $available])?
            /// Multiplies the lanes and adds two products next to each other.
            fn $pairs(left: $type, right: $type) -> $type: $i32[i < $i32_count] = {
                (($i16(left)[2 * i] as i32 * $i16(right)[2 * i] as i32) as i32).wrapping_add(
                    ($i16(left)[2 * i + 1] as i32 * $i16(right)[2 * i + 1] as i32) as i32)
            }
            /// Multiplies the bytes, those of `right` having a sign, and adds two products next to
            /// each other. The result is the integer closest to it that a lane can have.
            fn $byte_pairs(left: $type, right: $type) -> $type: $i16[i < $i16_count] = {
                let sum = $u8(left)[2 * i] as ExactNumber * $i8(right)[2 * i] as ExactNumber
                    + $u8(left)[2 * i + 1] as ExactNumber * $i8(right)[2 * i + 1] as ExactNumber;
                if sum < i16::MIN as ExactNumber {
                    i16::MIN
                } else if sum > i16::MAX as ExactNumber {
                    i16::MAX
                } else {
                    sum as i16
                }
            }
            /// How far apart the bytes of both are, added up for eight bytes at a time.
            fn $distances(left: $type, right: $type) -> $type: $u64[i < $u64_count] = {
                ($u8(left)[8 * i].abs_diff($u8(right)[8 * i]) as ExactNumber
                    + $u8(left)[8 * i + 1].abs_diff($u8(right)[8 * i + 1]) as ExactNumber
                    + $u8(left)[8 * i + 2].abs_diff($u8(right)[8 * i + 2]) as ExactNumber
                    + $u8(left)[8 * i + 3].abs_diff($u8(right)[8 * i + 3]) as ExactNumber
                    + $u8(left)[8 * i + 4].abs_diff($u8(right)[8 * i + 4]) as ExactNumber
                    + $u8(left)[8 * i + 5].abs_diff($u8(right)[8 * i + 5]) as ExactNumber
                    + $u8(left)[8 * i + 6].abs_diff($u8(right)[8 * i + 6]) as ExactNumber
                    + $u8(left)[8 * i + 7].abs_diff($u8(right)[8 * i + 7]) as ExactNumber) as u64
            }
        }
    };
}

/// Facts about seeing the same register in two ways. Nothing happens to it.
macro_rules! promise_view {
    ($(
        $(#[$attribute:meta])*
        fn $name:ident($register:ident: $type:ident): $view:ident[$i:ident < $count:literal] = $lane:tt
    )+) => {
        $(verus! {

        $(#[$attribute])*
        pub axiom fn $name($register: $type)
            ensures
                forall|$i: int| 0 <= $i < $count ==> #[trigger] $view($register)[$i] == ($lane),
        ;

        } // verus!
        #[cfg(test)]
        mod $name {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random, SameBits};

            #[test]
            fn is_true() {
                let mut random = Random::new();
                for _ in 0..ROUNDS {
                    let $register: $type = random.create_register();
                    for $i in 0..$count {
                        assert!($view($register)[$i].has_same_bits($lane), "lane {}", $i);
                    }
                }
            }
        }
        )+
    };
}

/// Numbers with a sign and without one.
macro_rules! promise_views {
    (
        $type:ident;
        $(
            $signed_name:ident: $signed_view:ident[$signed:ident; $count:literal],
                $unsigned_name:ident: $unsigned_view:ident[$unsigned:ident];
        )+
    ) => {
        promise_view! { $(
            fn $signed_name(register: $type): $signed_view[i < $count] = {
                $unsigned_view(register)[i] as $signed
            }
            fn $unsigned_name(register: $type): $unsigned_view[i < $count] = {
                $signed_view(register)[i] as $unsigned
            }
        )+ }
    };
}

/// Numbers, and those that are twice as wide.
macro_rules! promise_views_of_halves {
    (
        $type:ident;
        $(
            $half_name:ident: $half_view:ident[$half:ident; $half_count:literal],
                $wide_name:ident: $wide_view:ident[$wide:ident; $wide_count:literal], $width:literal;
        )+
    ) => {
        promise_view! { $(
            /// The less significant half comes first.
            fn $half_name(register: $type): $half_view[i < $half_count] = {
                if i % 2 == 0 {
                    $wide_view(register)[i / 2] as $half
                } else {
                    ($wide_view(register)[i / 2] >> $width) as $half
                }
            }
            /// The less significant half comes first.
            fn $wide_name(register: $type): $wide_view[i < $wide_count] = {
                $half_view(register)[2 * i] as $wide | ($half_view(register)[2 * i + 1] as $wide) << $width
            }
        )+ }
    };
}

/// Numbers of several bytes.
macro_rules! promise_views_of_bytes {
    (
        $type:ident, $bytes:ident;
        $($name:ident: $view:ident[$count:literal] by $find:ident;)+
    ) => {
        promise_view! { $(
            /// The least significant byte comes first.
            fn $name(register: $type): $view[i < $count] = { $find($bytes(register), i) }
        )+ }
    };
}

/// Instructions that make the lanes smaller, and put those of two registers into one.
macro_rules! promise_smaller_lanes {
    (
        $([if $available:ident])?
        $type:ident;
        $(
            $view:ident -> $small_view:ident: [$lane:ident; $count:literal],
                $half:literal in half a part: $pack:ident;
        )+
    ) => {
        promise_lanes! { $([if $available])? $(
            /// Each lane as the integer closest to it that the smaller lane can have. Each part of
            /// the result has the lanes of that part of `left` and then of `right`.
            fn $pack(left: $type, right: $type) -> $type: $small_view[i < $count] = {
                let from = i / $half / 2 * $half + i % $half;
                let value = (if i / $half % 2 == 0 {
                    $view(left)[from]
                } else {
                    $view(right)[from]
                }) as ExactNumber;
                if value < $lane::MIN as ExactNumber {
                    $lane::MIN
                } else if value > $lane::MAX as ExactNumber {
                    $lane::MAX
                } else {
                    value as $lane
                }
            }
        )+ }
    };
}

/// Instructions that look bytes up in each part of 16 bytes.
macro_rules! promise_bytes_at_positions {
    ($([if $available:ident])? $($type:ident as $view:ident[$count:literal]: $look_up:ident;)+) => {
        promise_lanes! { $([if $available])? $(
            /// The bytes of `bytes` at the positions in `positions`, which count from the start of
            /// the part that they are in, and of which the last four bits count. A position of 128
            /// or more gives 0.
            fn $look_up(bytes: $type, positions: $type) -> $type: $view[i < $count] = {
                let position = $view(positions)[i];
                if position < 128 {
                    $view(bytes)[i / 16 * 16 + (position % 16) as LaneNumber]
                } else {
                    0
                }
            }
        )+ }
    };
}

/// Instructions that take the bytes from some place on, in each part of 16 bytes.
macro_rules! promise_following_bytes {
    ($([if $available:ident])? $(
        $type:ident as $view:ident[$count:literal]:
            $following:ident for $number:ident, like [$($tested:literal),+];
    )+) => {
        promise_constants! { $([if $available])? $(
            /// The bytes from number `FIRST` on in each part. Those of `next` come after `bytes`.
            fn $following(next: $type, bytes: $type) -> $type: $view[i < $count] = {
                if i % 16 + (FIRST as LaneNumber) < 16 {
                    $view(bytes)[i + (FIRST as LaneNumber)]
                } else {
                    $view(next)[i + (FIRST as LaneNumber) - 16]
                }
            } for FIRST: $number in 0..16, like [$($tested),+]
        )+ }
    };
}

/// Instructions that read the values at several positions of a slice.
macro_rules! promise_gathers {
    ([if $available:ident] $($rows:tt)+) => {
        promise_gathers! {
            @each [$available(),] { if !$available() { return; } } $($rows)+
        }
    };
    (@each $requires:tt $skip:tt $(
        [$value:ident] at $positions_type:ident as $positions_view:ident
            -> $type:ident as $view:ident[$count:literal]:
            $gather:ident($values:ident, $positions:ident) by $body:block;
    )+) => {
        $(
        declare_instruction! {
            /// The value at each position. Nothing checks the bounds while the query runs.
            fn $gather [] ($values: &[$value], $positions: $positions_type) -> (result: $type)
            requires $requires [
                forall|i: int|
                    0 <= i < $count ==> 0 <= #[trigger] $positions_view($positions)[i] < $values.len(),
            ]
            ensures [
                forall|i: int|
                    0 <= i < $count ==> #[trigger] $view(result)[i]
                        == $values[$positions_view($positions)[i] as int],
            ]
            $body
        }

        #[cfg(test)]
        mod $gather {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random, SameBits};

            #[test]
            fn keeps_its_promise() {
                $skip
                let mut random = Random::new();
                for _ in 0..ROUNDS {
                    let values: [$value; 64 / size_of::<$value>()] = random.create_register();
                    // SAFETY: a register can have any bits.
                    let positions: $positions_type = unsafe {
                        std::mem::transmute($positions_view(random.create_register())
                            .map(|position| position.rem_euclid(values.len() as _)))
                    };
                    let result = super::$gather(&values, positions);
                    for i in 0..$count {
                        let position = $positions_view(positions)[i] as usize;
                        assert!($view(result)[i].has_same_bits(values[position]), "lane {}", i);
                    }
                }
            }
        }
        )+
    };
    ($($rows:tt)+) => {
        promise_gathers! { @each [] {} $($rows)+ }
    };
}

/// Instructions that read or write only the values that are marked, so that the others do not
/// have to exist.
macro_rules! promise_marked_memory {
    ([if $available:ident] $($rows:tt)+) => {
        promise_marked_memory! {
            @each [$available(),] { if !$available() { return; } } $($rows)+
        }
    };
    (@each $requires:tt $skip:tt
        #$comment:tt
        $marks:ident: $marks_type:ident, $i:ident => $is_marked:tt;
        $(
            [$value:ident] in $type:ident as $view:ident[$count:literal], or $rest:literal:
                $load:ident($from:ident) by $load_body:block,
                $store:ident($to:ident, $register:ident) by $store_body:block;
        )+
    ) => {
        $(
        declare_instruction! {
            /// Reads the values from `start` on that are marked. The other lanes are 0.
            #$comment
            fn $load [] (values: &[$value], start: usize, $marks: $marks_type) -> (result: $type)
            requires $requires [
                start <= values.len(),
                forall|$i: int| #![auto] 0 <= $i < $count && $is_marked ==> start + $i < values.len(),
            ]
            ensures [
                forall|$i: int|
                    0 <= $i < $count ==> #[trigger] $view(result)[$i] == if $is_marked {
                        values[start + $i]
                    } else {
                        $rest
                    },
            ]
            {
                let $from = values.as_ptr().add(start);
                $load_body
            }
        }

        declare_instruction! {
            /// Writes over the values from `start` on that are marked.
            #$comment
            fn $store [] (
                values: &mut [$value],
                start: usize,
                $marks: $marks_type,
                $register: $type
            ) -> (result: ())
            requires $requires [
                start <= old(values).len(),
                forall|$i: int|
                    #![auto]
                    0 <= $i < $count && $is_marked ==> start + $i < old(values).len(),
            ]
            ensures [
                final(values).len() == old(values).len(),
                forall|$i: int|
                    0 <= $i < $count && $is_marked ==> #[trigger] $view($register)[$i]
                        == final(values)[start + $i],
                forall|place: int|
                    0 <= place < old(values).len() && !(start <= place < start + $count && {
                        let $i = place - start;
                        $is_marked
                    }) ==> #[trigger] final(values)[place] == old(values)[place],
            ]
            {
                let $to = values.as_mut_ptr().add(start);
                $store_body
            }
        }

        #[cfg(test)]
        mod $load {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random, SameBits};

            #[test]
            fn keeps_its_promise() {
                $skip
                let mut random = Random::new();
                for round in 0..ROUNDS {
                    let values: [$value; $count] = random.create_register();
                    let $marks: $marks_type = random.create_register();
                    let register: $type = random.create_register();
                    let is_marked: [bool; $count] = std::array::from_fn(|$i| $is_marked);
                    let needed = is_marked.iter().rposition(|is_marked| *is_marked).map(|i| i + 1);
                    let mut written = values;
                    let start = round % ($count + 1 - needed.unwrap_or(0));

                    let result = $view(super::$load(&values, start, $marks));
                    $store(&mut written, start, $marks, register);

                    let mut promised = values;
                    for i in 0..$count {
                        if is_marked[i] {
                            assert!(result[i].has_same_bits(values[start + i]), "lane {}", i);
                            promised[start + i] = $view(register)[i];
                        } else {
                            assert!(result[i].has_same_bits($rest), "lane {}", i);
                        }
                    }
                    let mut both = written.iter().zip(promised);
                    assert!(both.all(|(written, promised)| written.has_same_bits(promised)));
                }
            }
        }
        )+
    };
    ($($rows:tt)+) => {
        promise_marked_memory! { @each [] {} $($rows)+ }
    };
}
