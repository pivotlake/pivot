//! Reads numbers that start with the most significant byte, which is how a decimal is stored that
//! has more digits than 64 bits have room for.

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
#[cfg(verus_only)]
use crate::scan::page_encoding::signed_number_of;
#[cfg(verus_only)]
use vstd::arithmetic::power2::{
    lemma_pow2_adds, lemma_pow2_strictly_increases, lemma2_to64, lemma2_to64_rest, pow2,
};
use vstd::prelude::*;

verus! {

pub fn read_signed_number(bytes: &[u8]) -> (number: i128)
    requires
        0 < bytes.len() <= 16,
    ensures
        number == signed_number_of(bytes@),
{
    let mut number = bytes[0] as i8 as i128;
    let mut len: usize = 1;
    proof {
        let first = bytes@.take(1);
        let byte = bytes[0];
        assert(first =~= Seq::empty().push(byte));
        number_with_next_byte(Seq::empty(), byte);
        lemma2_to64();
        assert(byte < 128 ==> byte as i8 == byte) by (bit_vector);
        assert(byte >= 128 ==> byte as i8 == byte - 256) by (bit_vector);
    }
    while len < bytes.len()
        invariant
            0 < len <= bytes.len() <= 16,
            number == signed_number_of(bytes@.take(len as int)),
            -pow2((8 * len - 1) as nat) <= number < pow2((8 * len - 1) as nat),
        decreases bytes.len() - len,
    {
        proof {
            let earlier = bytes@.take(len as int);
            let next = bytes[len as int];
            assert(bytes@.take(len + 1) =~= earlier.push(next));
            number_with_next_byte(earlier, next);
            lemma2_to64();
            lemma2_to64_rest();
            lemma_pow2_adds(8, (8 * len - 1) as nat);
            lemma_pow2_adds(63, 64);
            if 8 * len + 7 < 127 {
                lemma_pow2_strictly_increases((8 * len + 7) as nat, 127);
            }
            assert(0x8000_0000_0000_0000 * 0x1_0000_0000_0000_0000
                == 0x8000_0000_0000_0000_0000_0000_0000_0000) by (compute_only);
        }
        number = number * 256 + bytes[len] as i128;
        len += 1;
    }
    proof {
        assert(bytes@.take(len as int) =~= bytes@);
    }
    number
}

proof fn number_with_next_byte(earlier: Seq<u8>, next: u8)
    ensures
        number_of(earlier.push(next).reverse()) == 256 * number_of(earlier.reverse()) + next,
        earlier.len() > 0 ==> signed_number_of(earlier.push(next)) == 256 * signed_number_of(
            earlier,
        ) + next,
{
    let reversed = earlier.push(next).reverse();
    assert(reversed.drop_first() =~= earlier.reverse());
    assert(reversed[0] == next);
    lemma_pow2_adds(8, 8 * earlier.len());
    lemma2_to64();
    assert(8 + 8 * earlier.len() == 8 * earlier.push(next).len());
}

} // verus!
