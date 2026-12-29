//! What the first bytes of a page have is also there if a reader has all of them.

use crate::facts::packed_bits::number_of_two_parts;
use crate::pipeline::bytes::number_of;
use crate::scan::delta_encoding::{delta_header, signed_varint, varint_at};
use crate::scan::page_encoding::{after, packed_number, varint};
use vstd::arithmetic::div_mod::{lemma_hoist_over_denominator, lemma_mod_multiples_vanish};
use vstd::arithmetic::mul::{lemma_mul_is_associative, lemma_mul_is_commutative};
use vstd::arithmetic::power2::{lemma_pow2_adds, lemma_pow2_pos, pow2};
use vstd::prelude::*;

verus! {

pub open spec fn starts_with(bytes: Seq<u8>, first: Seq<u8>) -> bool {
    &&& first.len() <= bytes.len()
    &&& bytes.take(first.len() as int) == first
}

/// The same after some bytes were left out of both.
pub proof fn rest_starts_with_rest(bytes: Seq<u8>, first: Seq<u8>, count: nat)
    requires
        starts_with(bytes, first),
        count <= first.len(),
    ensures
        starts_with(after(bytes, count), after(first, count)),
{
    let left = (first.len() - count) as int;
    assert(bytes.take(first.len() as int).skip(count as int) =~= after(bytes, count).take(left));
}

pub proof fn varint_is_in_first_bytes(bytes: Seq<u8>, first: Seq<u8>)
    requires
        starts_with(bytes, first),
        varint(first) is Some,
    ensures
        varint(bytes) == varint(first),
        (varint(first)->0).1 <= first.len(),
    decreases first.len(),
{
    assert(bytes.take(first.len() as int)[0] == bytes[0]);
    if first[0] >= 128 {
        let rest = first.drop_first();
        assert(bytes.drop_first().take(rest.len() as int) =~= rest);
        varint_is_in_first_bytes(bytes.drop_first(), rest);
    }
}

pub proof fn signed_varint_is_in_first_bytes(bytes: Seq<u8>, first: Seq<u8>)
    requires
        starts_with(bytes, first),
        signed_varint(first) is Some,
    ensures
        signed_varint(bytes) == signed_varint(first),
{
    varint_is_in_first_bytes(bytes, first);
}

proof fn varint_at_is_in_first_bytes(bytes: Seq<u8>, first: Seq<u8>, start: nat)
    requires
        starts_with(bytes, first),
        varint_at(first, start) is Some,
    ensures
        varint_at(bytes, start) == varint_at(first, start),
        start < first.len(),
{
    assert(after(first, start).len() > 0);
    rest_starts_with_rest(bytes, first, start);
    varint_is_in_first_bytes(after(bytes, start), after(first, start));
}

pub proof fn delta_header_is_in_first_bytes(bytes: Seq<u8>, first: Seq<u8>)
    requires
        starts_with(bytes, first),
        delta_header(first) is Some,
    ensures
        delta_header(bytes) == delta_header(first),
{
    varint_at_is_in_first_bytes(bytes, first, 0);
    let (_, end) = varint_at(first, 0)->0;
    varint_at_is_in_first_bytes(bytes, first, end);
    let (_, end) = varint_at(first, end)->0;
    varint_at_is_in_first_bytes(bytes, first, end);
    let (_, end) = varint_at(first, end)->0;
    assert(after(first, end).len() > 0);
    rest_starts_with_rest(bytes, first, end);
    signed_varint_is_in_first_bytes(after(bytes, end), after(first, end));
}

/// All bits of the number have to be there.
pub proof fn packed_number_is_in_first_bytes(bytes: Seq<u8>, first: Seq<u8>, width: nat, i: nat)
    requires
        starts_with(bytes, first),
        (i + 1) * width <= 8 * first.len(),
    ensures
        packed_number(first, width, i as int) == packed_number(bytes, width, i as int),
{
    let skipped = i * width;
    assert((i + 1) * width == skipped + width) by (nonlinear_arith)
        requires
            skipped == i * width,
    ;
    let above = (8 * first.len() - skipped - width) as nat;
    let low = number_of(first) as int;
    let high = number_of(bytes.skip(first.len() as int)) as int;
    number_of_two_parts(bytes, first.len());
    lemma_pow2_pos(skipped);
    lemma_pow2_pos(width);
    lemma_pow2_adds(width, above);
    lemma_pow2_adds(skipped, width + above);
    let factor = pow2(width) * pow2(above);
    lemma_mul_is_associative(pow2(skipped) as int, factor as int, high);
    lemma_mul_is_commutative(pow2(skipped) as int, factor * high);
    lemma_hoist_over_denominator(low, factor * high, pow2(skipped));
    lemma_mul_is_associative(pow2(width) as int, pow2(above) as int, high);
    lemma_mod_multiples_vanish(pow2(above) * high, low / pow2(skipped) as int, pow2(width) as int);
}

} // verus!
