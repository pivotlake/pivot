//! Reads only the selected numbers of a page, if each of them has the same number of bytes. Then
//! those between them do not have to be read.

use super::held_values::HeldNumber;
#[cfg(verus_only)]
use super::held_values::{fits, is_stored_as};
use super::page_values::{StoredAs, read_long_number, read_short_number};
#[cfg(verus_only)]
use super::page_values::{
    a_part_has_the_same_values, do_all_fit, is_long_number, is_short_number, len_of_value,
    value_of_page,
};
use super::picked_rows::pick_values;
#[cfg(verus_only)]
use super::picked_rows::row_in_block;
use super::selected_rows::count_in_block;
#[cfg(verus_only)]
use super::selected_rows::positions_are_apart;
#[cfg(verus_only)]
use crate::facts::row_bags::is_ascending;
use crate::pipeline::operator::create_error;
use crate::scan::decoding::pieces::{BytesToRead, Piece};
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

/// Whether each number has 4 or 8 bytes, which is what `read_picked_numbers` can read.
pub fn can_pick_numbers<T: HeldNumber>(physical_type: PhysicalType, column_type: &Type) -> bool {
    T::is_long(physical_type, column_type) || T::is_short(physical_type, column_type)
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
    let is_long = T::is_long(physical_type, column_type);
    let is_short = T::is_short(physical_type, column_type);
    if !is_long && !is_short {
        return Err(create_error("the numbers of a page can only be read in their order"));
    }
    let len = if is_long {
        8
    } else {
        4
    };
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
    let mut done = 0;
    while done < picked.len()
        invariant
            piece.is_of(all),
            all == values.bytes(),
            stored_as == (StoredAs { physical_type, column_type }),
            is_long == T::is_long_in(physical_type, *column_type),
            is_long || T::is_short_in(physical_type, *column_type),
            0 < len == len_of_value(physical_type),
            len == if is_long { 8nat } else { 4 },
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
        pick_numbers_of_piece(part, stored_as, is_long, picked_here, places_here);
        proof {
            assert forall|i: int| 0 <= i < done + here implies is_stored_as(
                value_of_page(
                    all,
                    ValueEncoding::Plain,
                    stored_as,
                    first + (picked[i] - picked[0]),
                ),
                (#[trigger] places[i]).held(),
                *column_type,
            ) by {
                if i < done {
                    assert(places[i] == before[i]);
                } else {
                    let k = i - done;
                    let in_piece = (picked[i] - picked[done as int]) as nat;
                    positions_are_apart(picked@, done as int, i);
                    positions_are_apart(picked@, i, done + here - 1);
                    assert(picked_here[k] == picked[i]);
                    assert(places[i] == places_here[k]);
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
    if !T::do_fit(places, column_type) {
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

/// Does what `read_picked_numbers` does if `bytes` start with the number for the first row.
#[inline(always)]
fn pick_numbers_of_piece<T: HeldNumber>(
    bytes: &[u8],
    stored_as: StoredAs<'_>,
    is_long: bool,
    picked: &[u32],
    places: &mut [T],
)
    requires
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
        is_long ==> T::is_long_in(stored_as.physical_type, *stored_as.column_type),
        !is_long ==> T::is_short_in(stored_as.physical_type, *stored_as.column_type),
        len_of_value(stored_as.physical_type) == if is_long { 8nat } else { 4 },
        (picked[picked.len() - 1] - picked[0] + 1) * len_of_value(stored_as.physical_type)
            <= bytes.len(),
    ensures
        final(places).len() == old(places).len(),
        forall|i: int|
            0 <= i < final(places).len() ==> is_stored_as(
                value_of_page(
                    bytes@,
                    ValueEncoding::Plain,
                    stored_as,
                    picked[i] - picked[0],
                ),
                (#[trigger] final(places)[i]).held(),
                *stored_as.column_type,
            ),
{
    let StoredAs { physical_type, column_type } = stored_as;
    let stored = Ghost((physical_type, *column_type));
    proof {
        positions_are_apart(picked@, 0, picked.len() - 1);
    }
    if is_long {
        pick_long_numbers(bytes, picked, places, stored);
    } else {
        pick_short_numbers(bytes, picked, places, stored);
    }
    proof {
        assert forall|i: int| 0 <= i < places.len() implies is_stored_as(
            value_of_page(bytes@, ValueEncoding::Plain, stored_as, picked[i] - picked[0]),
            (#[trigger] places[i]).held(),
            *column_type,
        ) by {
            reveal(value_of_page);
            positions_are_apart(picked@, 0, i);
            positions_are_apart(picked@, i, picked.len() - 1);
            let row = picked[i] - picked[0];
            assert(row * 8 == 8 * row && row * 4 == 4 * row);
        }
    }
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
