//! Reads only the selected numbers of a page, if each of them has the same number of bytes. Then
//! those between them do not have to be read.

use super::held_values::HeldNumber;
#[cfg(verus_only)]
use super::held_values::{fits, is_stored_as};
use super::page_values::{StoredAs, read_long_number, read_long_numbers, read_short_number};
#[cfg(verus_only)]
use super::page_values::{
    a_part_has_the_same_values, do_all_fit, is_long_number, is_short_number, len_of_value,
    value_of_page,
};
use super::picked_rows::pick_values;
#[cfg(verus_only)]
use super::picked_rows::row_in_block;
use super::selected_rows::{are_mostly_in_stretches, count_in_block, count_neighbors};
#[cfg(verus_only)]
use crate::facts::row_bags::{is_ascending, positions_are_apart};
use crate::pipeline::operator::create_error;
use crate::scan::decoding::picked_texts::are_few_picked;
use crate::scan::decoding::pieces::{BytesToRead, Piece};
use crate::scan::decoding::signed_numbers::read_signed_number_at;
use crate::scan::decoding::split_bytes::SplitBytes;
#[cfg(verus_only)]
use crate::scan::decoding::split_bytes::is_part_at;
#[cfg(verus_only)]
use crate::scan::page_encoding::ValueEncoding;
use dispatch::UnaryError;
use parquet_engine::PhysicalType;
use planner::types::Type;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// How a page has its numbers. Each of them takes the same number of bytes.
#[derive(Clone, Copy)]
enum NumberBytes {
    Long,
    Short,
    /// Decimals with so many bytes, where the first one is the most significant.
    Digits(usize),
}

impl NumberBytes {
    spec fn is_of<T: HeldNumber>(self, stored_as: StoredAs<'_>) -> bool {
        let StoredAs { physical_type, column_type } = stored_as;
        match self {
            NumberBytes::Long => T::is_long_in(physical_type, *column_type),
            NumberBytes::Short => T::is_short_in(physical_type, *column_type),
            NumberBytes::Digits(len) => {
                &&& physical_type == PhysicalType::FixedLenByteArray(len)
                &&& 0 < len <= 16
                &&& T::are_digits_in(*column_type)
            },
        }
    }

    spec fn len(self) -> nat {
        match self {
            NumberBytes::Long => 8,
            NumberBytes::Short => 4,
            NumberBytes::Digits(len) => len as nat,
        }
    }

    fn count(self) -> (count: usize)
        ensures
            count == self.len(),
    {
        match self {
            NumberBytes::Long => 8,
            NumberBytes::Short => 4,
            NumberBytes::Digits(len) => len,
        }
    }
}

fn find_number_bytes<T: HeldNumber>(stored_as: StoredAs<'_>) -> (found: Option<NumberBytes>)
    ensures
        found matches Some(number_bytes) ==> {
            &&& number_bytes.is_of::<T>(stored_as)
            &&& number_bytes.len() == len_of_value(stored_as.physical_type)
            &&& number_bytes.len() > 0
        },
{
    let StoredAs { physical_type, column_type } = stored_as;
    if T::is_long(physical_type, column_type) {
        return Some(NumberBytes::Long);
    }
    if T::is_short(physical_type, column_type) {
        return Some(NumberBytes::Short);
    }
    match physical_type {
        PhysicalType::FixedLenByteArray(len) if 0 < len && len <= 16 && T::are_digits(
            column_type,
        ) => Some(NumberBytes::Digits(len)),
        _ => None,
    }
}

/// Whether `read_picked_numbers` can read the numbers of a page, and takes less time for the rows
/// at `picked` than reading all between them.
pub fn can_pick_numbers<T: HeldNumber>(stored_as: StoredAs<'_>, picked: &[u32]) -> bool
    requires
        0 < picked.len(),
        is_ascending(picked@),
{
    match find_number_bytes::<T>(stored_as) {
        Some(NumberBytes::Digits(_)) => are_few_picked(picked),
        Some(_) => true,
        None => false,
    }
}

/// Reads the numbers for the rows at `picked`, where the first of them has the number at `first` of
/// `values`. Fails if `can_pick_numbers` is false.
pub fn read_picked_numbers<T: HeldNumber>(
    values: &SplitBytes,
    stored_as: StoredAs<'_>,
    first: usize,
    picked: &[u32],
    places: &mut [T],
) -> (result: Result<(), UnaryError>)
    requires
        T::is_number_for(*stored_as.column_type),
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        first + (picked[picked.len() - 1] - picked[0]) < usize::MAX,
    ensures
        final(places).len() == old(places).len(),
        result is Ok ==> {
            &&& do_all_fit(final(places)@, *stored_as.column_type)
            &&& forall|i: int|
                0 <= i < final(places).len() ==> is_stored_as(
                    value_of_page(
                        values.bytes(),
                        ValueEncoding::Plain,
                        stored_as,
                        first + (picked[i] - picked[0]),
                    ),
                    (#[trigger] final(places)[i]).held(),
                    *stored_as.column_type,
                )
        },
{
    let StoredAs { physical_type, column_type } = stored_as;
    let ghost all = values.bytes();
    let Some(number_bytes) = find_number_bytes::<T>(stored_as) else {
        return Err(create_error("the numbers of a page can only be read in their order"));
    };
    let len = number_bytes.count();
    let last = picked.len() - 1;
    proof {
        positions_are_apart(picked@, 0, last as int);
    }
    let count = (picked[last] - picked[0]) as usize + 1;
    let byte_count = values.count_bytes()?;
    let there = byte_count / len;
    if there < first || there - first < count {
        return Err(create_error("a page has less values than rows"));
    }
    let mut piece = Piece::create_empty();
    let mut size = 0;
    let mut done = 0;
    while done < picked.len()
        invariant
            piece.is_of(all),
            all == values.bytes(),
            stored_as == (StoredAs { physical_type, column_type }),
            number_bytes.is_of::<T>(stored_as),
            0 < len == number_bytes.len() == len_of_value(physical_type),
            0 < picked.len() == places.len() == old(places).len(),
            last == picked.len() - 1,
            is_ascending(picked@),
            count == picked[last as int] - picked[0] + 1,
            byte_count == all.len(),
            first + count <= there == byte_count as nat / len as nat,
            done <= picked.len(),
            forall|i: int|
                0 <= i < done ==> is_stored_as(
                    value_of_page(
                        all,
                        ValueEncoding::Plain,
                        stored_as,
                        first + (picked[i] - picked[0]),
                    ),
                    (#[trigger] places[i]).held(),
                    *column_type,
                ),
            forall|i: int| 0 <= i < done ==> (#[trigger] places[i]).is_within(size),
        decreases picked.len() - done,
    {
        proof {
            positions_are_apart(picked@, 0, done as int);
            positions_are_apart(picked@, done as int, last as int);
        }
        let row = first + (picked[done] - picked[0]) as usize;
        proof {
            assert(row * len + len <= there * len <= byte_count) by (nonlinear_arith)
                requires
                    row + 1 <= there,
                    there == byte_count as int / len as int,
                    len > 0,
            ;
        }
        let start = row * len;
        piece.go_to(BytesToRead::Split(values), start, len)?;
        let part = piece.get_from(start, Ghost(all));
        let in_part = part.len() / len;
        proof {
            assert(0 < in_part && in_part * len <= part.len()) by (nonlinear_arith)
                requires
                    in_part == part.len() as int / len as int,
                    0 < len <= part.len(),
            ;
        }
        let here = count_in_block(picked, done, in_part);
        let ghost before = places@;
        let picked_here = slice_subrange(picked, done, done + here);
        let (_, rest) = places.split_at_mut(done);
        let (places_here, _) = rest.split_at_mut(here);
        proof {
            let row_count = picked[done + here - 1] - picked[done as int] + 1;
            assert(picked_here[here - 1] == picked[done + here - 1]);
            assert(row_count * len <= in_part * len) by (nonlinear_arith)
                requires
                    row_count <= in_part,
            ;
        }
        let size_here = pick_numbers_of_piece(
            part,
            stored_as,
            number_bytes,
            picked_here,
            places_here,
        )?;
        let ghost earlier_size = size;
        size = if size_here > size {
            size_here
        } else {
            size
        };
        proof {
            assert forall|i: int| 0 <= i < done + here implies {
                &&& is_stored_as(
                    value_of_page(
                        all,
                        ValueEncoding::Plain,
                        stored_as,
                        first + (picked[i] - picked[0]),
                    ),
                    (#[trigger] places[i]).held(),
                    *column_type,
                )
                &&& places[i].is_within(size)
            } by {
                if i < done {
                    assert(places[i] == before[i]);
                    places[i].is_within_a_larger_one(earlier_size, size);
                } else {
                    let k = i - done;
                    let in_piece = (picked[i] - picked[done as int]) as nat;
                    positions_are_apart(picked@, done as int, i);
                    positions_are_apart(picked@, i, done + here - 1);
                    assert(picked_here[k] == picked[i]);
                    assert(places[i] == places_here[k]);
                    places[i].is_within_a_larger_one(size_here, size);
                    assert((in_piece + 1) * len <= in_part * len) by (nonlinear_arith)
                        requires
                            in_piece + 1 <= in_part,
                    ;
                    a_part_has_the_same_numbers(all, part@, stored_as, row as nat, in_piece);
                }
            }
        }
        done += here;
    }
    if !T::do_sizes_fit(size, column_type) && !T::do_fit(places, column_type) {
        return Err(create_error("a decimal has more digits than its column can have"));
    }
    Ok(())
}

proof fn a_part_has_the_same_numbers(
    all: Seq<u8>,
    part: Seq<u8>,
    stored_as: StoredAs<'_>,
    first: nat,
    i: nat,
)
    requires
        0 < len_of_value(stored_as.physical_type),
        is_part_at(all, part, (first * len_of_value(stored_as.physical_type)) as int),
        (i + 1) * len_of_value(stored_as.physical_type) <= part.len(),
    ensures
        value_of_page(part, ValueEncoding::Plain, stored_as, i as int) == value_of_page(
            all,
            ValueEncoding::Plain,
            stored_as,
            (first + i) as int,
        ),
{
    let StoredAs { physical_type, column_type } = stored_as;
    reveal(value_of_page);
    a_part_has_the_same_values(all, part, physical_type, *column_type, first, i);
}

/// Does what `read_picked_numbers` does if `bytes` start with the number for the first row, but does
/// not check whether the numbers fit. Returns a size that all of them are within.
#[inline(always)]
fn pick_numbers_of_piece<T: HeldNumber>(
    bytes: &[u8],
    stored_as: StoredAs<'_>,
    number_bytes: NumberBytes,
    picked: &[u32],
    places: &mut [T],
) -> (result: Result<u64, UnaryError>)
    requires
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        number_bytes.is_of::<T>(stored_as),
        number_bytes.len() == len_of_value(stored_as.physical_type),
        (picked[picked.len() - 1] - picked[0] + 1) * len_of_value(stored_as.physical_type)
            <= bytes.len(),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(size) ==> forall|i: int|
            0 <= i < final(places).len() ==> {
                &&& is_stored_as(
                    value_of_page(
                        bytes@,
                        ValueEncoding::Plain,
                        stored_as,
                        picked[i] - picked[0],
                    ),
                    (#[trigger] final(places)[i]).held(),
                    *stored_as.column_type,
                )
                &&& final(places)[i].is_within(size)
            },
{
    let StoredAs { physical_type, column_type } = stored_as;
    let stored = Ghost((physical_type, *column_type));
    proof {
        positions_are_apart(picked@, 0, picked.len() - 1);
        let row_count = picked[picked.len() - 1] - picked[0] + 1;
        let len = number_bytes.len();
        assert(number_bytes is Long ==> len == 8);
        assert(number_bytes is Short ==> len == 4);
        assert(len == 8 ==> row_count * len == 8 * row_count) by (nonlinear_arith);
        assert(len == 4 ==> row_count * len == 4 * row_count) by (nonlinear_arith);
    }
    match number_bytes {
        NumberBytes::Long => {
            let has_limit = matches!(column_type, Type::Decimal { .. });
            if has_limit && are_mostly_in_stretches(picked) {
                return read_stretches_of_long_numbers(bytes, stored_as, picked, places);
            }
            pick_long_numbers(bytes, picked, places, stored)
        },
        NumberBytes::Short => pick_short_numbers(bytes, picked, places, stored),
        NumberBytes::Digits(len) => {
            return pick_digits(bytes, len, stored_as, picked, places);
        },
    }
    proof {
        assert forall|i: int| 0 <= i < places.len() implies {
            &&& is_stored_as(
                value_of_page(bytes@, ValueEncoding::Plain, stored_as, picked[i] - picked[0]),
                (#[trigger] places[i]).held(),
                *column_type,
            )
            &&& places[i].is_within(u64::MAX)
        } by {
            places[i].all_are_within_the_largest();
            reveal(value_of_page);
            positions_are_apart(picked@, 0, i);
            positions_are_apart(picked@, i, picked.len() - 1);
            let row = picked[i] - picked[0];
            assert(row * 8 == 8 * row && row * 4 == 4 * row);
        }
    }
    Ok(u64::MAX)
}

/// Reads the numbers of each stretch of rows that follow each other like those of a page that has
/// all its rows selected. This also finds a size that all of them are within, which takes no extra
/// time while the processor waits for the next numbers.
fn read_stretches_of_long_numbers<T: HeldNumber>(
    bytes: &[u8],
    stored_as: StoredAs<'_>,
    picked: &[u32],
    places: &mut [T],
) -> (result: Result<u64, UnaryError>)
    requires
        T::is_long_in(stored_as.physical_type, *stored_as.column_type),
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(size) ==> forall|i: int|
            0 <= i < final(places).len() ==> {
                &&& is_stored_as(
                    value_of_page(
                        bytes@,
                        ValueEncoding::Plain,
                        stored_as,
                        picked[i] - picked[0],
                    ),
                    (#[trigger] final(places)[i]).held(),
                    *stored_as.column_type,
                )
                &&& final(places)[i].is_within(size)
            },
{
    let ghost column_type = *stored_as.column_type;
    let mut size = 0;
    let mut done = 0;
    while done < picked.len()
        invariant
            T::is_long_in(stored_as.physical_type, column_type),
            column_type == *stored_as.column_type,
            done <= picked.len() == places.len() == old(places).len(),
            is_ascending(picked@),
            forall|i: int|
                0 <= i < done ==> {
                    &&& is_stored_as(
                        value_of_page(
                            bytes@,
                            ValueEncoding::Plain,
                            stored_as,
                            picked[i] - picked[0],
                        ),
                        (#[trigger] places[i]).held(),
                        column_type,
                    )
                    &&& places[i].is_within(size)
                },
        decreases picked.len() - done,
    {
        let count = count_neighbors(picked, done, picked.len() - done);
        proof {
            positions_are_apart(picked@, 0, done as int);
        }
        let first = (picked[done] - picked[0]) as usize;
        let ghost before = places@;
        let ghost earlier_size = size;
        let (_, rest) = places.split_at_mut(done);
        let (places_here, _) = rest.split_at_mut(count);
        let size_here = read_long_numbers::<T, true>(bytes, stored_as, first, places_here)?;
        size = if size_here > size {
            size_here
        } else {
            size
        };
        proof {
            reveal(value_of_page);
            assert forall|i: int| 0 <= i < done + count implies {
                &&& is_stored_as(
                    value_of_page(
                        bytes@,
                        ValueEncoding::Plain,
                        stored_as,
                        picked[i] - picked[0],
                    ),
                    (#[trigger] places[i]).held(),
                    column_type,
                )
                &&& places[i].is_within(size)
            } by {
                if i < done {
                    assert(places[i] == before[i]);
                    places[i].is_within_a_larger_one(earlier_size, size);
                } else {
                    let k = i - done;
                    assert(places[i] == places_here[k]);
                    assert(picked[done + k] == picked[done as int] + k);
                    places[i].is_within_a_larger_one(size_here, size);
                }
            }
        }
        done += count;
    }
    Ok(size)
}

/// Reads decimals that have `len` bytes each, and returns a size that all of them are within. Fails
/// if one has more digits than `T` has room for.
fn pick_digits<T: HeldNumber>(
    bytes: &[u8],
    len: usize,
    stored_as: StoredAs<'_>,
    picked: &[u32],
    places: &mut [T],
) -> (result: Result<u64, UnaryError>)
    requires
        NumberBytes::Digits(len).is_of::<T>(stored_as),
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        (picked[picked.len() - 1] - picked[0] + 1) * len <= bytes.len(),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(size) ==> forall|i: int|
            0 <= i < final(places).len() ==> {
                &&& is_stored_as(
                    value_of_page(
                        bytes@,
                        ValueEncoding::Plain,
                        stored_as,
                        picked[i] - picked[0],
                    ),
                    (#[trigger] final(places)[i]).held(),
                    *stored_as.column_type,
                )
                &&& final(places)[i].is_within(size)
            },
{
    let ghost column_type = *stored_as.column_type;
    let first = picked[0];
    let last = picked.len() - 1;
    let mut size = 0;
    for i in 0..picked.len()
        invariant
            NumberBytes::Digits(len).is_of::<T>(stored_as),
            column_type == *stored_as.column_type,
            picked.len() == places.len() == old(places).len(),
            last == picked.len() - 1,
            first == picked[0],
            is_ascending(picked@),
            (picked[last as int] - first + 1) * len <= bytes.len(),
            forall|j: int|
                0 <= j < i ==> {
                    &&& is_stored_as(
                        value_of_page(bytes@, ValueEncoding::Plain, stored_as, picked[j] - first),
                        (#[trigger] places[j]).held(),
                        column_type,
                    )
                    &&& places[j].is_within(size)
                },
    {
        proof {
            positions_are_apart(picked@, 0, i as int);
            positions_are_apart(picked@, i as int, last as int);
            let row = picked[i as int] - first;
            assert(0 <= row * len && row * len + len <= (picked[last as int] - first + 1) * len)
                by (nonlinear_arith)
                requires
                    0 <= row <= picked[last as int] - first,
            ;
        }
        let start = (picked[i] - first) as usize * len;
        let digits = read_signed_number_at(bytes, start, len);
        let Some(value) = T::of_digits(digits, Ghost(column_type)) else {
            return Err(create_error("a decimal has more digits than its column can have"));
        };
        proof {
            reveal(value_of_page);
        }
        size = value.add_to_size(size);
        places[i] = value;
    }
    Ok(size)
}

fn pick_long_numbers<T: HeldNumber>(
    bytes: &[u8],
    picked: &[u32],
    places: &mut [T],
    stored: Ghost<(PhysicalType, Type)>,
)
    requires
        T::is_long_in(stored@.0, stored@.1),
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        8 * (picked[picked.len() - 1] - picked[0]) + 8 <= bytes.len(),
    ensures
        final(places).len() == old(places).len(),
        forall|i: int|
            0 <= i < final(places).len() ==> is_long_number(
                #[trigger] final(places)[i],
                bytes@,
                picked[i] - picked[0],
                stored@,
            ),
{
    let read = |row: usize| -> (number: T)
        requires
            T::is_long_in(stored@.0, stored@.1),
            8 * row + 8 <= bytes.len(),
        ensures
            is_long_number(number, bytes@, row as int, stored@),
        { read_long_number(bytes, row, stored) };
    pick_values(read, picked, places);
    proof {
        assert forall|i: int| 0 <= i < places.len() implies is_long_number(
            #[trigger] places[i],
            bytes@,
            picked[i] - picked[0],
            stored@,
        ) by {
            positions_are_apart(picked@, 0, i);
            assert(read.ensures((row_in_block(picked@, i),), places[i]));
        }
    }
}

fn pick_short_numbers<T: HeldNumber>(
    bytes: &[u8],
    picked: &[u32],
    places: &mut [T],
    stored: Ghost<(PhysicalType, Type)>,
)
    requires
        T::is_short_in(stored@.0, stored@.1),
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        4 * (picked[picked.len() - 1] - picked[0]) + 4 <= bytes.len(),
    ensures
        final(places).len() == old(places).len(),
        forall|i: int|
            0 <= i < final(places).len() ==> is_short_number(
                #[trigger] final(places)[i],
                bytes@,
                picked[i] - picked[0],
                stored@,
            ),
{
    let read = |row: usize| -> (number: T)
        requires
            T::is_short_in(stored@.0, stored@.1),
            4 * row + 4 <= bytes.len(),
        ensures
            is_short_number(number, bytes@, row as int, stored@),
        { read_short_number(bytes, row, stored) };
    pick_values(read, picked, places);
    proof {
        assert forall|i: int| 0 <= i < places.len() implies is_short_number(
            #[trigger] places[i],
            bytes@,
            picked[i] - picked[0],
            stored@,
        ) by {
            positions_are_apart(picked@, 0, i);
            assert(read.ensures((row_in_block(picked@, i),), places[i]));
        }
    }
}

} // verus!
