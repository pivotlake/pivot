//! Writes down an instruction together with its promise and a test of it. The test runs the code
//! of the promise itself on the processor, so it cannot test anything else than what is promised.
//!
//! The macros here take one instruction at a time. Those in `families` take a table with all
//! instructions that do the same with another type of number.
//!
//! `[if has_avx512]` before the instructions says that not every processor has them. A caller has
//! to prove that this one does, and the tests do nothing on one that does not.

#[macro_use]
mod families;
#[cfg(test)]
pub(crate) mod registers;
#[cfg(target_arch = "x86_64")]
#[macro_use]
mod x86;

/// What the lanes of a register are numbered with.
#[cfg(test)]
pub(crate) type LaneNumber = usize;
#[cfg(verus_only)]
pub(crate) type LaneNumber = vstd::prelude::int;

/// A number that is not rounded, and does not start over if it is large.
#[cfg(test)]
pub(crate) type ExactNumber = i128;
#[cfg(verus_only)]
pub(crate) type ExactNumber = vstd::prelude::int;

/// The function that runs an instruction. Nothing proves that it keeps its promise.
macro_rules! declare_instruction {
    (
        $(#[$attribute:meta])*
        fn $name:ident [$($constant:tt)*] (
            $($input:ident: $type:ty),+ $(,)?
        ) -> ($result:ident: $result_type:ty)
        requires [$($requires:tt)*] [$($more_requires:tt)*] ensures [$($ensures:tt)+] $body:block
    ) => {
        verus! {

        $(#[$attribute])*
        #[verifier::external_body]
        #[inline(always)]
        pub fn $name $($constant)* ($($input: $type),+) -> ($result: $result_type)
            requires
                $($requires)*
                $($more_requires)*
            ensures
                $($ensures)+
        {
            // SAFETY: the processor has the instruction. Pivot does not start on one that has not,
            // or the caller has proved it.
            trusted_body!(unsafe { $body })
        }

        } // verus!
    };
}

/// Instructions that calculate a register from others. `u64x2[i < 2] = { .. }` says what each of
/// the two lanes of the result is, if it is seen as numbers of type `u64`. Nothing is promised of
/// the lanes for which `if { .. }` after it is false.
macro_rules! promise_lanes {
    ([if $available:ident] $($instructions:tt)+) => {
        promise_lanes! {
            @each [$available(),] { if !$available() { return; } } $($instructions)+
        }
    };
    (@each $requires:tt $skip:tt $(
        $(#[$attribute:meta])*
        fn $name:ident(
            $($input:ident: $type:ident),+ $(,)?
        ) -> $result:ident: $view:ident[$i:ident < $count:literal] = $lane:tt
            $(if $condition:tt)? $(by $body:block)?
    )+) => {
        $(
        declare_instruction! {
            $(#[$attribute])*
            fn $name [] ($($input: $type),+) -> (result: $result)
            requires $requires []
            ensures [
                forall|$i: int| 0 <= $i < $count $(&& ($condition))? ==> #[trigger] $view(result)[$i] == ($lane),
            ]
            { run_instruction!($name($($input),+) $(by $body)?) }
        }

        #[cfg(test)]
        mod $name {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random, SameBits};

            #[test]
            fn keeps_its_promise() {
                $skip
                let mut random = Random::new();
                for _ in 0..ROUNDS {
                    $(let $input: $type = random.create_register();)+
                    let result = super::$name($($input),+);
                    for $i in 0..$count {
                        $(
                        let is_promised = $condition;
                        if !is_promised {
                            continue;
                        }
                        )?
                        assert!($view(result)[$i].has_same_bits($lane), "lane {}", $i);
                    }
                }
            }
        }
        )+
    };
    ($($instructions:tt)+) => {
        promise_lanes! { @each [] {} $($instructions)+ }
    };
}

/// The same for instructions with a number that has to be known when the code is compiled.
/// `for BITS in 1..64, like [1, 63]` says which ones there are, and which are tested.
macro_rules! promise_constants {
    ([if $available:ident] $($instructions:tt)+) => {
        promise_constants! {
            @each [$available(),] { if !$available() { return; } } $($instructions)+
        }
    };
    (@each $requires:tt $skip:tt $(
        $(#[$attribute:meta])*
        fn $name:ident(
            $($input:ident: $type:ident),+ $(,)?
        ) -> $result:ident: $view:ident[$i:ident < $count:literal] = $lane:tt
            for $constant:ident: $number:ident in $first:literal..$end:literal, like [$($tested:literal),+]
    )+) => {
        $(
        declare_instruction! {
            $(#[$attribute])*
            fn $name [<const $constant: $number>] ($($input: $type),+) -> (result: $result)
            requires $requires [$first <= $constant < $end,]
            ensures [
                forall|$i: int| 0 <= $i < $count ==> #[trigger] $view(result)[$i] == ($lane),
            ]
            { arch::$name::<$constant>($($input),+) }
        }

        #[cfg(test)]
        mod $name {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random, SameBits};

            fn test_constant<const $constant: $number>(random: &mut Random) {
                $(let $input: $type = random.create_register();)+
                let result = super::$name::<$constant>($($input),+);
                for $i in 0..$count {
                    assert!($view(result)[$i].has_same_bits($lane), "lane {}", $i);
                }
            }

            #[test]
            fn keeps_its_promise() {
                $skip
                let mut random = Random::new();
                for _ in 0..ROUNDS {
                    $(test_constant::<$tested>(&mut random);)+
                }
            }
        }
        )+
    };
    ($($instructions:tt)+) => {
        promise_constants! { @each [] {} $($instructions)+ }
    };
}

/// The same for instructions that calculate one number.
macro_rules! promise_numbers {
    ($(
        $(#[$attribute:meta])*
        fn $name:ident(
            $($input:ident: $type:ident),+ $(,)?
        ) -> $number:ident = $promised:tt $(by $body:block)?
    )+) => {
        $(
        declare_instruction! {
            $(#[$attribute])*
            fn $name [] ($($input: $type),+) -> (result: $number)
            requires [] []
            ensures [result == ($promised),]
            { run_instruction!($name($($input),+) $(by $body)?) }
        }

        #[cfg(test)]
        mod $name {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random};

            #[test]
            fn keeps_its_promise() {
                let mut random = Random::new();
                for _ in 0..ROUNDS {
                    $(let $input: $type = random.create_register();)+
                    assert_eq!(super::$name($($input),+), $promised);
                }
            }
        }
        )+
    };
}

/// How values get from memory into a register, from there back into memory, and a single value
/// into all lanes.
macro_rules! promise_memory {
    ([if $available:ident] $($rows:tt)+) => {
        promise_memory! {
            @each [$available(),] { if !$available() { return; } } $($rows)+
        }
    };
    (@each $requires:tt $skip:tt $(
        $type:ident as $view:ident: [$value:ident; $count:literal], $load:ident, $store:ident, $fill:ident
    )+) => {
        $(
        declare_instruction! {
            /// Reads the values from `start` on. Nothing checks the bounds while the query runs.
            fn $load [] (values: &[$value], start: usize) -> (result: $type)
            requires $requires [start + $count <= values.len(),]
            ensures [
                forall|i: int| 0 <= i < $count ==> #[trigger] $view(result)[i] == values[start + i],
            ]
            {
                debug_assert!(start + $count <= values.len());
                values.as_ptr().add(start).cast::<$type>().read_unaligned()
            }
        }

        declare_instruction! {
            /// Writes over the values from `start` on.
            fn $store [] (values: &mut [$value], start: usize, register: $type) -> (result: ())
            requires $requires [start + $count <= old(values).len(),]
            ensures [
                final(values).len() == old(values).len(),
                forall|i: int|
                    0 <= i < $count ==> #[trigger] final(values)[start + i] == $view(register)[i],
                forall|i: int|
                    0 <= i < old(values).len() && !(start <= i < start + $count)
                        ==> #[trigger] final(values)[i] == old(values)[i],
            ]
            {
                debug_assert!(start + $count <= values.len());
                values.as_mut_ptr().add(start).cast::<$type>().write_unaligned(register)
            }
        }

        declare_instruction! {
            /// Has `value` in every lane.
            fn $fill [] (value: $value) -> (result: $type)
            requires $requires []
            ensures [forall|i: int| 0 <= i < $count ==> #[trigger] $view(result)[i] == value,]
            { std::mem::transmute::<[$value; $count], $type>([value; $count]) }
        }

        #[cfg(test)]
        mod $load {
            use super::*;
            use crate::simd::instructions::registers::SameBits;

            #[test]
            fn keeps_its_promise() {
                $skip
                let values: [$value; $count + 3] = std::array::from_fn(|i| i as $value);
                let mut stored = [0 as $value; $count + 3];

                let loaded = super::$load(&values, 1);
                $store(&mut stored, 2, loaded);
                let filled = $view($fill(7 as $value));

                assert!((0..$count).all(|i| $view(loaded)[i].has_same_bits(values[1 + i])));
                let is_right = |i: usize| match (2..$count + 2).contains(&i) {
                    true => stored[i].has_same_bits(values[i - 1]),
                    false => stored[i].has_same_bits(0 as $value),
                };
                assert!((0..$count + 3).all(is_right));
                assert!((0..$count).all(|i| filled[i].has_same_bits(7 as $value)));
            }
        }
        )+
    };
    ($($rows:tt)+) => {
        promise_memory! { @each [] {} $($rows)+ }
    };
}

/// The types of registers. Verus knows nothing about them.
macro_rules! declare_registers {
    ($($type:ident as $specification:ident)+) => {
        $(verus! {

        #[verifier::external_type_specification]
        #[verifier::external_body]
        pub struct $specification($type);

        } // verus!
        )+
    };
}

/// What the lanes of a register are, the first one of which comes first in memory.
macro_rules! view_registers {
    ($($type:ident as $view:ident: [$lane:ident; $count:literal])+) => {
        $(verus! {

        pub uninterp spec fn $view(register: $type) -> [$lane; $count];

        } // verus!
        #[cfg(test)]
        pub(crate) fn $view(register: $type) -> [$lane; $count] {
            // SAFETY: both have the same size, and any bits are right for both.
            unsafe { std::mem::transmute(register) }
        }
        )+
    };
}

/// The body of an instruction: the one of the same name in `core::arch`, or `$body`.
#[cfg(not(verus_only))]
macro_rules! run_instruction {
    ($name:ident($($input:ident),+)) => { arch::$name($($input),+) };
    ($name:ident($($input:ident),+) by $body:block) => { $body };
}
