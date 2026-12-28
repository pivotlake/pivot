//! Writes down an instruction together with its promise and a test of it. The test runs the code
//! of the promise itself on the processor, so it cannot test anything else than what is promised.

/// Instructions that calculate a register from others. `u64x2[i < 2] = { .. }` says what each of
/// the two lanes of the result is, if it is seen as numbers of type `u64`.
macro_rules! promise_lanes {
    ($(
        $(#[$attribute:meta])*
        fn $name:ident($($input:ident: $type:ident),+ $(,)?) -> $result:ident: $view:ident[$i:ident < $count:literal] = { $($lane:tt)+ } $(by $body:block)?
    )+) => {
        $(verus! {

        $(#[$attribute])*
        #[verifier::external_body]
        #[inline(always)]
        pub fn $name($($input: $type),+) -> (result: $result)
            ensures
                forall|$i: int| 0 <= $i < $count ==> #[trigger] $view(result)[$i] == ({ $($lane)+ }),
        {
            // SAFETY: every processor that this is compiled for has the instruction.
            trusted_body!(unsafe { run_instruction!($name($($input),+) $(by $body)?) })
        }

        } // verus!
        )+

        #[cfg(test)]
        mod lane_tests {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random, SameBits};

            $(
                #[test]
                fn $name() {
                    let mut random = Random::new();
                    for _ in 0..ROUNDS {
                        $(let $input: $type = random.create_register();)+
                        let result = super::$name($($input),+);
                        for $i in 0..$count {
                            let promised = { $($lane)+ };
                            assert!($view(result)[$i].has_same_bits(promised), "lane {}", $i);
                        }
                    }
                }
            )+
        }
    };
}

/// The same for instructions that shift by a number of bits which has to be known when the code
/// is compiled. `for BITS in [1, 63] < 64` says which ones are tested, and what is too many.
macro_rules! promise_shifts {
    ($(
        $(#[$attribute:meta])*
        fn $name:ident($input:ident: $type:ident) -> $result:ident: $view:ident[$i:ident < $count:literal] = { $($lane:tt)+ } for BITS in [$($tested:literal),+] < $width:literal
    )+) => {
        $(verus! {

        $(#[$attribute])*
        #[verifier::external_body]
        #[inline(always)]
        pub fn $name<const BITS: i32>($input: $type) -> (result: $result)
            requires
                0 < BITS < $width,
            ensures
                forall|$i: int| 0 <= $i < $count ==> #[trigger] $view(result)[$i] == ({ $($lane)+ }),
        {
            // SAFETY: every processor that this is compiled for has the instruction.
            trusted_body!(unsafe { arch::$name::<BITS>($input) })
        }

        } // verus!
        )+

        #[cfg(test)]
        mod shift_tests {
            use super::*;
            use crate::simd::instructions::registers::{ROUNDS, Random, SameBits};

            $(
                #[test]
                fn $name() {
                    fn assert_shifts<const BITS: i32>(random: &mut Random) {
                        let $input: $type = random.create_register();
                        let result = super::$name::<BITS>($input);
                        for $i in 0..$count {
                            let promised = { $($lane)+ };
                            assert!($view(result)[$i].has_same_bits(promised), "lane {}", $i);
                        }
                    }
                    let mut random = Random::new();
                    for _ in 0..ROUNDS {
                        $(assert_shifts::<$tested>(&mut random);)+
                    }
                }
            )+
        }
    };
}

/// How values get from memory into a register, from there back into memory, and a single value
/// into all lanes.
macro_rules! promise_memory {
    ($(
        $type:ident as $view:ident: [$value:ty; $count:literal], $load:ident, $store:ident, $fill:ident
    )+) => {
        $(verus! {

        /// Reads the values from `start` on. Nothing checks the bounds while the query runs.
        #[verifier::external_body]
        #[inline(always)]
        pub fn $load(values: &[$value], start: usize) -> (result: $type)
            requires
                start + $count <= values.len(),
            ensures
                forall|i: int| 0 <= i < $count ==> #[trigger] $view(result)[i] == values[start + i],
        {
            // SAFETY: the values are there, as every caller proves.
            trusted_body!({
                debug_assert!(start + $count <= values.len());
                unsafe { values.as_ptr().add(start).cast::<$type>().read_unaligned() }
            })
        }

        /// Writes over the values from `start` on.
        #[verifier::external_body]
        #[inline(always)]
        pub fn $store(values: &mut [$value], start: usize, register: $type)
            requires
                start + $count <= old(values).len(),
            ensures
                final(values).len() == old(values).len(),
                forall|i: int| 0 <= i < $count ==> #[trigger] final(values)[start + i] == $view(register)[i],
                forall|i: int|
                    0 <= i < old(values).len() && !(start <= i < start + $count) ==> #[trigger] final(values)[i]
                        == old(values)[i],
        {
            // SAFETY: the values are there, as every caller proves.
            trusted_body!({
                debug_assert!(start + $count <= values.len());
                unsafe { values.as_mut_ptr().add(start).cast::<$type>().write_unaligned(register) }
            })
        }

        /// Has `value` in every lane.
        #[verifier::external_body]
        #[inline(always)]
        pub fn $fill(value: $value) -> (result: $type)
            ensures
                forall|i: int| 0 <= i < $count ==> #[trigger] $view(result)[i] == value,
        {
            // SAFETY: a register is as large as the array, and any bits are right for both.
            trusted_body!(unsafe { std::mem::transmute::<[$value; $count], $type>([value; $count]) })
        }

        } // verus!
        )+

        #[cfg(test)]
        mod memory_tests {
            use super::*;
            use crate::simd::instructions::registers::SameBits;

            $(
                #[test]
                fn $load() {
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
            )+
        }
    };
}

/// The body of an instruction: the one of the same name in `core::arch`, or `$body`.
#[cfg(not(verus_only))]
macro_rules! run_instruction {
    ($name:ident($($input:ident),+)) => { arch::$name($($input),+) };
    ($name:ident($($input:ident),+) by $body:block) => { $body };
}

#[cfg(test)]
pub(crate) mod registers {
    /// How often a test runs an instruction.
    pub const ROUNDS: usize = 100_000;

    /// Values for which an instruction may have to do something special.
    const SPECIAL_BITS: [u64; 14] = [
        0,
        1,
        u64::MAX,
        i64::MAX as u64,
        i64::MIN as u64,
        0x0000_0001_0000_0001,
        0x7fff_ffff_8000_0000,
        0xffff_ffff_0000_0000,
        0x7f80_0000_ff80_0000,
        0x3ff0_0000_0000_0000,
        0xbff0_0000_0000_0000,
        0x7ff0_0000_0000_0000,
        0xfff0_0000_0000_0000,
        0x7ff8_0000_0000_0000,
    ];

    /// Random numbers, which are the same in every run.
    pub struct Random {
        state: u64,
    }

    impl Random {
        pub fn new() -> Self {
            Random {
                state: 0x243f_6a88_85a3_08d3,
            }
        }

        fn create_number(&mut self) -> u64 {
            self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mixed = (self.state ^ (self.state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            mixed ^ (mixed >> 31)
        }

        /// Eight bytes, of which many are the same in two registers.
        fn create_word(&mut self) -> u64 {
            let number = self.create_number();
            match number % 4 {
                0 => self.create_number(),
                1 => u64::from_le_bytes(self.create_number().to_le_bytes().map(|byte| byte % 3)),
                _ => SPECIAL_BITS[(number >> 8) as usize % SPECIAL_BITS.len()],
            }
        }

        /// A register, which is any type of 16 or 32 bytes for which all bits are right.
        pub fn create_register<R: Copy>(&mut self) -> R {
            let words: [u64; 4] = std::array::from_fn(|_| self.create_word());
            assert!(size_of::<R>() <= size_of_val(&words));
            // SAFETY: the words are as long as a register, and a register can have any bits.
            unsafe { words.as_ptr().cast::<R>().read_unaligned() }
        }
    }

    /// Whether two values are the same. A NaN has to be the same NaN.
    pub trait SameBits {
        fn has_same_bits(self, other: Self) -> bool;
    }

    macro_rules! compare_values {
        ($($type:ident),*) => {
            $(impl SameBits for $type {
                fn has_same_bits(self, other: Self) -> bool {
                    self == other
                }
            })*
        };
    }

    compare_values!(bool, i32, i64, u8, u16, u32, u64);

    impl SameBits for f32 {
        fn has_same_bits(self, other: Self) -> bool {
            self.to_bits() == other.to_bits()
        }
    }

    impl SameBits for f64 {
        fn has_same_bits(self, other: Self) -> bool {
            self.to_bits() == other.to_bits()
        }
    }
}
