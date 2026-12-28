//! Registers to test the instructions with.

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

    /// Eight bytes, of which many are the same in two registers. Often they are one or two small
    /// numbers, as an instruction needs them that moves bits.
    fn create_word(&mut self) -> u64 {
        let number = self.create_number();
        let small = |bits: u64| (bits % 140) as i64 - 70;
        match number % 6 {
            0 => self.create_number(),
            1 => u64::from_le_bytes(self.create_number().to_le_bytes().map(|byte| byte % 3)),
            2 => small(number >> 8) as u64,
            3 => (small(number >> 8) as u64) << 32 | u64::from(small(number >> 32) as u32),
            _ => SPECIAL_BITS[(number >> 8) as usize % SPECIAL_BITS.len()],
        }
    }

    /// A register, or another type of up to 64 bytes for which all bits are right.
    pub fn create_register<R: Copy>(&mut self) -> R {
        let words: [u64; 8] = std::array::from_fn(|_| self.create_word());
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

compare_values!(bool, i8, i16, i32, i64, u8, u16, u32, u64);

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
