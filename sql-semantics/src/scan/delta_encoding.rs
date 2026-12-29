//! What the bytes of a Parquet page mean that has the differences between its numbers and not the
//! numbers themselves.
//!
//! Such a page starts with a header, see `DeltaHeader`. Blocks follow, which have the differences.
//! Each starts with the smallest one it has. The others are stored as how much larger they are,
//! which takes few bits. A block has several parts, so that not all of its numbers need as many
//! bits as the largest one.
//!
//! A page of texts has their lengths in this way, and then all texts.
//!
//! The definitions return `None` for what they do not describe, like a page whose bytes end too
//! early.

#[cfg(verus_only)]
use crate::scan::page_encoding::{after, unpack, varint};
#[cfg(verus_only)]
use vstd::arithmetic::power2::pow2;
use vstd::prelude::*;

verus! {

/// The number at the start of `bytes`, which can be negative, and in how many bytes it is.
pub open spec fn signed_varint(bytes: Seq<u8>) -> Option<(int, nat)> {
    match varint(bytes) {
        Some((number, len)) => Some(
            (
                if number % 2 == 0 {
                    number as int / 2
                } else {
                    -(number as int / 2) - 1
                },
                len,
            ),
        ),
        None => None,
    }
}

/// What a page starts with.
pub struct DeltaHeader {
    /// How many differences a part of a block has.
    pub part_len: nat,
    /// How many parts a block has.
    pub part_count: nat,
    /// How many numbers the page has.
    pub count: nat,
    pub first_number: int,
    /// In how many bytes the header is.
    pub len: nat,
}

/// The number that starts at `start`, and where it ends.
pub open spec fn varint_at(bytes: Seq<u8>, start: nat) -> Option<(nat, nat)> {
    match varint(after(bytes, start)) {
        Some((number, len)) => Some((number, start + len)),
        None => None,
    }
}

pub open spec fn delta_header(bytes: Seq<u8>) -> Option<DeltaHeader> {
    match varint_at(bytes, 0) {
        Some((block_len, end)) => match varint_at(bytes, end) {
            Some((part_count, end)) => match varint_at(bytes, end) {
                Some((count, end)) => match signed_varint(after(bytes, end)) {
                    Some((first_number, last_len)) => {
                        let part_len = block_len / part_count;
                        let len = end + last_len;
                        if part_count > 0 && block_len > 0 && block_len % part_count == 0
                            && part_len % 32 == 0 {
                            Some(DeltaHeader { part_len, part_count, count, first_number, len })
                        } else {
                            None
                        }
                    },
                    None => None,
                },
                None => None,
            },
            None => None,
        },
        None => None,
    }
}

pub open spec fn smaller_of(left: nat, right: nat) -> nat {
    if left <= right {
        left
    } else {
        right
    }
}

/// The first `count` differences in the parts of a block, and where these parts end. For each part
/// there is a byte in `widths`, which says how many bits a number of it has. All of them have to
/// be added to `smallest`. A part always has the bytes for `part_len` numbers.
pub open spec fn differences_in_parts(
    bytes: Seq<u8>,
    widths: Seq<u8>,
    part_len: nat,
    smallest: int,
    count: nat,
) -> Option<(Seq<int>, nat)>
    decreases widths.len(),
{
    if widths.len() == 0 || count == 0 {
        Some((Seq::empty(), 0))
    } else {
        let width = widths[0] as nat;
        let len = part_len * width / 8;
        let count_here = smaller_of(part_len, count);
        let later = differences_in_parts(
            after(bytes, len),
            widths.drop_first(),
            part_len,
            smallest,
            (count - count_here) as nat,
        );
        match later {
            Some((later, later_len)) if width <= 64 && count_here * width <= 8 * bytes.len() => {
                let numbers = unpack(bytes, width, count_here);
                let differences = numbers.map_values(|number: nat| smallest + number);
                Some((differences + later, len + later_len))
            },
            _ => None,
        }
    }
}

/// The first `count` differences in the blocks, and where these blocks end.
pub open spec fn differences_in_blocks(
    bytes: Seq<u8>,
    part_len: nat,
    part_count: nat,
    count: nat,
) -> Option<(Seq<int>, nat)>
    decreases count,
{
    if count == 0 {
        Some((Seq::empty(), 0))
    } else {
        match signed_varint(bytes) {
            Some((smallest, smallest_len)) => {
                let widths = after(bytes, smallest_len);
                let parts = after(widths, part_count);
                let count_here = smaller_of(part_len * part_count, count);
                if part_count > widths.len() || count_here == 0 {
                    None
                } else {
                    let widths = widths.take(part_count as int);
                    match differences_in_parts(parts, widths, part_len, smallest, count_here) {
                        Some((here, len)) => {
                            let later = differences_in_blocks(
                                after(parts, len),
                                part_len,
                                part_count,
                                (count - count_here) as nat,
                            );
                            match later {
                                Some((later, later_len)) => Some(
                                    (here + later, smallest_len + part_count + len + later_len),
                                ),
                                None => None,
                            }
                        },
                        None => None,
                    }
                }
            },
            None => None,
        }
    }
}

pub open spec fn sum_of_first(numbers: Seq<int>, count: nat) -> int
    decreases count,
{
    if count == 0 {
        0
    } else {
        sum_of_first(numbers, (count - 1) as nat) + numbers[count - 1]
    }
}

/// The 64 bits of `number`. A number that needs more loses the others.
pub open spec fn bits_of(number: int) -> u64 {
    (number % (pow2(64) as int)) as u64
}

/// All numbers of a page, as their bits, and where the last block ends.
pub open spec fn numbers_from_differences(bytes: Seq<u8>) -> Option<(Seq<u64>, nat)> {
    match delta_header(bytes) {
        Some(header) => if header.count == 0 {
            Some((Seq::empty(), header.len))
        } else {
            let blocks = differences_in_blocks(
                after(bytes, header.len),
                header.part_len,
                header.part_count,
                (header.count - 1) as nat,
            );
            match blocks {
                Some((differences, len)) => Some(
                    (add_differences(header.first_number, differences), header.len + len),
                ),
                None => None,
            }
        },
        None => None,
    }
}

/// The number at `i` of a page, as its bits. What follows it in the page does not matter.
pub open spec fn number_from_differences(bytes: Seq<u8>, i: nat) -> Option<u64> {
    match delta_header(bytes) {
        Some(header) if i < header.count => {
            let blocks = differences_in_blocks(
                after(bytes, header.len),
                header.part_len,
                header.part_count,
                i,
            );
            match blocks {
                Some((differences, _)) => Some(
                    bits_of(header.first_number + sum_of_first(differences, i)),
                ),
                None => None,
            }
        },
        _ => None,
    }
}

/// `first_number`, and then what each of the differences leads to.
pub open spec fn add_differences(first_number: int, differences: Seq<int>) -> Seq<u64> {
    Seq::new(
        differences.len() + 1,
        |i: int| bits_of(first_number + sum_of_first(differences, i as nat)),
    )
}

/// How many bytes the first `count` texts have whose lengths these are.
pub open spec fn len_of_texts(lengths: Seq<u64>, count: nat) -> nat
    decreases count,
{
    if count == 0 {
        0
    } else {
        len_of_texts(lengths, (count - 1) as nat) + lengths[count - 1] as u32 as nat
    }
}

/// The text at `i` of a page that has the lengths of all texts first.
pub open spec fn text_after_lengths(bytes: Seq<u8>, i: nat) -> Option<Seq<u8>> {
    match numbers_from_differences(bytes) {
        Some((lengths, lengths_len)) => {
            let start = lengths_len + len_of_texts(lengths, i);
            let end = lengths_len + len_of_texts(lengths, i + 1);
            if i < lengths.len() && end <= bytes.len() {
                Some(bytes.subrange(start as int, end as int))
            } else {
                None
            }
        },
        None => None,
    }
}

} // verus!
