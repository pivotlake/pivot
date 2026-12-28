//! Splits the bytes of a page into its parts, and reads the numbers of them.

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::pipeline::bytes::read_u32;
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
use crate::pipeline::ring_memory::{SlabAllocator, create_slab_column};
use crate::scan::decoding::packed_numbers::MAX_WIDTH;
#[cfg(verus_only)]
use crate::scan::decoding::runs::are_first_numbers;
use crate::scan::decoding::runs::read_numbers;
#[cfg(verus_only)]
use crate::scan::page_encoding::{
    bits_for, boolean_runs, numbers_in_runs, page_levels, page_positions, split_page,
};
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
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

/// Reads the level of each row, from the first part of a page.
pub fn read_levels(
    allocator: &mut SlabAllocator,
    level_bytes: &[u8],
    max_level: u16,
    row_count: usize,
) -> (result: Result<SlabColumn<u32>, UnaryError>)
    ensures
        result matches Ok(levels) ==> are_first_numbers(
            levels.values(),
            page_levels(level_bytes@, max_level as nat),
            row_count as nat,
        ),
{
    read_numbers(allocator, level_bytes, count_bits(max_level), row_count)
}

/// Reads the first `most` positions in a dictionary that a page has as its values.
pub fn read_positions(
    allocator: &mut SlabAllocator,
    value_bytes: &[u8],
    most: usize,
) -> (result: Result<SlabColumn<u32>, UnaryError>)
    ensures
        result matches Ok(positions) ==> are_first_numbers(
            positions.values(),
            page_positions(value_bytes@),
            most as nat,
        ),
{
    if value_bytes.is_empty() {
        return create_slab_column(allocator, 0);
    }
    let width = value_bytes[0] as u32;
    if width > MAX_WIDTH {
        return Err(create_error("the positions of a page have too many bits"));
    }
    let runs = slice_subrange(value_bytes, 1, value_bytes.len());
    read_numbers(allocator, runs, width, most)
}

/// Reads the first `most` values of a page that has booleans as runs. A one is true.
pub fn read_booleans(
    allocator: &mut SlabAllocator,
    value_bytes: &[u8],
    most: usize,
) -> (result: Result<SlabColumn<u32>, UnaryError>)
    ensures
        result matches Ok(values) ==> {
            &&& boolean_runs(value_bytes@) is Some
            &&& are_first_numbers(
                values.values(),
                numbers_in_runs(boolean_runs(value_bytes@)->0, 1),
                most as nat,
            )
        },
{
    if value_bytes.len() < 4 {
        return Err(create_error("a page ends before its values start"));
    }
    let len = read_u32(value_bytes, 0) as usize;
    proof {
        assert(value_bytes@.subrange(0, 4) =~= value_bytes@.take(4));
    }
    if value_bytes.len() - 4 < len {
        return Err(create_error("a page ends before its values do"));
    }
    read_numbers(allocator, slice_subrange(value_bytes, 4, 4 + len), 1, most)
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
