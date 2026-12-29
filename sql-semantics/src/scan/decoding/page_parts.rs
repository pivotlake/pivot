//! Splits the bytes of a page into its parts.

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::pipeline::bytes::read_u32;
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::scan::page_encoding::{bits_for, boolean_runs, split_page};
use dispatch::UnaryError;
#[cfg(verus_only)]
use vstd::arithmetic::power2::{lemma_pow2_unfold, lemma2_to64, pow2};
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

pub struct PageParts<'a> {
    /// Runs with a level for each row. Empty if no value can be missing.
    pub levels: &'a [u8],
    /// The values that are not missing.
    pub values: &'a [u8],
}

/// Finds out where the values of `page` start. Fails if the page ends before that.
pub fn find_page_parts<'a>(page: &'a [u8], max_level: u16) -> (result: Result<
    PageParts<'a>,
    UnaryError,
>)
    ensures
        result matches Ok(parts) ==> split_page(page@, max_level as nat) == Some(
            (parts.levels@, parts.values@),
        ),
{
    if max_level == 0 {
        let levels = slice_subrange(page, 0, 0);
        proof {
            assert(levels@ =~= Seq::empty());
        }
        return Ok(PageParts { levels, values: page });
    }
    if page.len() < 4 {
        return Err(create_error("a page ends before its levels start"));
    }
    let len = read_u32(page, 0) as usize;
    proof {
        assert(page@.subrange(0, 4) =~= page@.take(4));
    }
    if page.len() - 4 < len {
        return Err(create_error("a page ends before its levels do"));
    }
    let values = slice_subrange(page, 4 + len, page.len());
    Ok(PageParts { levels: slice_subrange(page, 4, 4 + len), values })
}

/// The runs of a page with booleans, which follow their length. Fails if the page ends before them.
pub fn find_boolean_runs(values: &[u8]) -> (result: Result<&[u8], UnaryError>)
    ensures
        result matches Ok(runs) ==> boolean_runs(values@) == Some(runs@),
{
    let parts = find_page_parts(values, 1)?;
    Ok(parts.levels)
}

/// How many bits it takes to write any number up to `largest`.
pub fn count_bits(largest: u16) -> (count: u32)
    ensures
        count == bits_for(largest as nat),
        count <= 16,
{
    let mut count = 0;
    let mut rest = largest;
    proof {
        lemma2_to64();
    }
    while rest > 0
        invariant
            count + bits_for(rest as nat) == bits_for(largest as nat),
            count <= 16,
            rest as nat * pow2(count as nat) <= largest,
        decreases rest,
    {
        proof {
            lemma2_to64();
            lemma_pow2_unfold((count + 1) as nat);
            let power = pow2(count as nat) as int;
            if count == 16 {
                assert(rest * power >= power) by (nonlinear_arith)
                    requires
                        rest >= 1,
                        power >= 0,
                ;
            }
            assert(rest / 2 * (2 * power) <= rest * power) by (nonlinear_arith)
                requires
                    power >= 0,
                    rest / 2 * 2 <= rest,
            ;
        }
        rest /= 2;
        count += 1;
    }
    count
}

} // verus!
