//! Reads only the selected numbers of a page, if each of them has the same number of bytes. Then
//! those between them do not have to be read.

use super::held_values::HeldNumber;
#[cfg(verus_only)]
use super::held_values::{fits, is_stored_as};
use super::page_values::{StoredAs, find_bytes, read_long_number, read_short_number};
#[cfg(verus_only)]
use super::page_values::{do_all_fit, is_long_number, is_short_number, value_of_page};
use super::picked_rows::pick_values;
#[cfg(verus_only)]
use super::picked_rows::row_in_block;
#[cfg(verus_only)]
use super::selected_rows::positions_are_apart;
#[cfg(verus_only)]
use crate::facts::row_bags::is_ascending;
use crate::pipeline::operator::create_error;
#[cfg(verus_only)]
use crate::scan::page_encoding::ValueEncoding;
use dispatch::UnaryError;
use parquet_engine::PhysicalType;
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// Whether each number has 4 or 8 bytes, which is what `read_picked_numbers` can read.
pub fn can_pick_numbers<T: HeldNumber>(physical_type: PhysicalType, column_type: &Type) -> bool {
    T::is_long(physical_type, column_type) || T::is_short(physical_type, column_type)
}

/// Reads the numbers for the rows at `picked`, where the first of them has the number at `first` of
/// `values`. Fails if `can_pick_numbers` is false.
pub fn read_picked_numbers<T: HeldNumber>(
    values: &[u8],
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
                        values@,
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
    let stored = Ghost((physical_type, *column_type));
    proof {
        positions_are_apart(picked@, 0, picked.len() - 1);
    }
    let count = (picked[picked.len() - 1] - picked[0]) as usize + 1;
    if T::is_long(physical_type, column_type) {
        let bytes = find_bytes(values, 8, first, count)?;
        pick_long_numbers(bytes, picked, places, stored);
        proof {
            assert forall|i: int| 0 <= i < places.len() implies is_stored_as(
                value_of_page(
                    values@,
                    ValueEncoding::Plain,
                    stored_as,
                    first + (picked[i] - picked[0]),
                ),
                (#[trigger] places[i]).held(),
                *column_type,
            ) by {
                reveal(value_of_page);
                positions_are_apart(picked@, 0, i);
                positions_are_apart(picked@, i, picked.len() - 1);
                let row = picked[i] - picked[0];
                let start = 8 * (first + row);
                assert(is_long_number(places[i], bytes@, row, stored@));
                assert(bytes@.subrange(8 * row, 8 * row + 8) =~= values@.subrange(
                    start,
                    start + 8,
                ));
            }
        }
    } else if T::is_short(physical_type, column_type) {
        let bytes = find_bytes(values, 4, first, count)?;
        pick_short_numbers(bytes, picked, places, stored);
        proof {
            assert forall|i: int| 0 <= i < places.len() implies is_stored_as(
                value_of_page(
                    values@,
                    ValueEncoding::Plain,
                    stored_as,
                    first + (picked[i] - picked[0]),
                ),
                (#[trigger] places[i]).held(),
                *column_type,
            ) by {
                reveal(value_of_page);
                positions_are_apart(picked@, 0, i);
                positions_are_apart(picked@, i, picked.len() - 1);
                let row = picked[i] - picked[0];
                let start = 4 * (first + row);
                assert(is_short_number(places[i], bytes@, row, stored@));
                assert(bytes@.subrange(4 * row, 4 * row + 4) =~= values@.subrange(
                    start,
                    start + 4,
                ));
            }
        }
    } else {
        return Err(create_error("the numbers of a page can only be read in their order"));
    }
    if !T::do_fit(places, column_type) {
        return Err(create_error("a decimal has more digits than its column can have"));
    }
    Ok(())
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
