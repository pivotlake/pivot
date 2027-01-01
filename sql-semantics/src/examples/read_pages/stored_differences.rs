//! Reads numbers from a page that has the differences between them.

use super::held_values::HeldNumber;
#[cfg(verus_only)]
use super::held_values::{is_stored_as, value_of_long, value_of_short};
use super::page_values::StoredAs;
#[cfg(verus_only)]
use super::page_values::{are_all_within, do_all_fit, value_of_page};
#[cfg(verus_only)]
use crate::facts::row_bags::is_ascending;
use crate::pipeline::operator::create_error;
use crate::scan::decoding::differences::DifferenceReader;
#[cfg(verus_only)]
use crate::scan::decoding::differences::is_converted;
use crate::scan::decoding::pieces::BytesToRead;
#[cfg(verus_only)]
use crate::scan::decoding::signed_numbers::is_long_within;
use crate::scan::decoding::split_bytes::SplitBytes;
#[cfg(verus_only)]
use crate::scan::page_encoding::ValueEncoding;
use dispatch::UnaryError;
use parquet_engine::PhysicalType;
use vstd::prelude::*;

verus! {

/// If at most one of so many rows is picked, reading only their numbers takes less time than
/// reading all in between.
const ROWS_FOR_EACH_PICKED: usize = 24;

/// Whether it takes less time to read only the numbers for the rows at `picked` than to read all
/// from the first to the last of them.
pub fn can_pick_differences(picked: &[u32]) -> bool
    requires
        0 < picked.len(),
        is_ascending(picked@),
{
    let row_count = (picked[picked.len() - 1] - picked[0]) as usize + 1;
    picked.len() <= row_count / ROWS_FOR_EACH_PICKED
}

/// Which number of the page is the one at `i` of those that are read from the one at `first` on.
/// These are all if `picked` is `None`, and otherwise those for the rows at `picked`.
pub open spec fn find_number(first: int, picked: Option<&[u32]>, i: int) -> int {
    match picked {
        Some(picked) => first + (picked[i] - picked[0]),
        None => first + i,
    }
}

/// Whether `places` have the numbers of `values` that `find_number` says.
pub open spec fn are_found_numbers<T: HeldNumber>(
    places: Seq<T>,
    values: Seq<u8>,
    stored_as: StoredAs<'_>,
    first: int,
    picked: Option<&[u32]>,
) -> bool {
    forall|i: int|
        0 <= i < places.len() ==> is_stored_as(
            value_of_page(
                values,
                ValueEncoding::DeltaBinaryPacked,
                stored_as,
                find_number(first, picked, i),
            ),
            (#[trigger] places[i]).held(),
            *stored_as.column_type,
        )
}

/// Reads the numbers that `find_number` says. Returns a size that all of them are within. Fails if
/// there are less.
pub fn read_differences<T: HeldNumber>(
    reader: &mut DifferenceReader,
    values: &SplitBytes,
    stored_as: StoredAs<'_>,
    first: usize,
    picked: Option<&[u32]>,
    places: &mut [T],
) -> (result: Result<u64, UnaryError>)
    requires
        old(reader).is_in(values.bytes(), first as nat),
        picked matches Some(picked) ==> 0 < picked.len() == old(places).len() && is_ascending(
            picked@,
        ),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(size) ==> {
            &&& are_all_within(final(places)@, size)
            &&& final(reader).is_in(
                values.bytes(),
                (find_number(first as int, picked, final(places).len() - 1) + 1) as nat,
            )
            &&& are_found_numbers(
                final(places)@,
                values.bytes(),
                stored_as,
                first as int,
                picked,
            )
        },
{
    let StoredAs { physical_type, column_type } = stored_as;
    let bytes = BytesToRead::Split(values);
    let ghost all = values.bytes();
    let stored = Ghost((physical_type, *column_type));
    let start = Ghost(first as nat);
    if matches!(physical_type, PhysicalType::Int32) && T::is_short(physical_type, column_type) {
        let convert = |number: u64| -> (held: T)
            requires
                T::is_short_in(stored@.0, stored@.1),
            ensures
                is_stored_as(
                    value_of_short(number as u32, stored@.0, stored@.1),
                    held.held(),
                    stored@.1,
                ),
            { T::of_short(number as u32, stored) };
        let _size = match picked {
            Some(picked) => reader.read_picked(bytes, picked, places, convert, start)?,
            None => reader.read(bytes, places, convert, start)?,
        };
        proof {
            reveal(value_of_page);
            assert forall|i: int| 0 <= i < places.len() implies {
                &&& is_stored_as(
                    value_of_page(
                        all,
                        ValueEncoding::DeltaBinaryPacked,
                        stored_as,
                        find_number(first as int, picked, i),
                    ),
                    (#[trigger] places[i]).held(),
                    *column_type,
                )
                &&& places[i].is_within(u64::MAX)
            } by {
                let number = find_number(first as int, picked, i) as nat;
                assert(is_converted(all, number, places[i], _size, convert));
                places[i].all_are_within_the_largest();
            }
        }
        return Ok(u64::MAX);
    }
    if !matches!(physical_type, PhysicalType::Int64) || !T::is_long(physical_type, column_type) {
        return Err(create_error("a column has integers but another type"));
    }
    let convert = |number: u64| -> (held: T)
        requires
            T::is_long_in(stored@.0, stored@.1),
        ensures
            is_stored_as(value_of_long(number, stored@.0, stored@.1), held.held(), stored@.1),
            forall|size: u64| #[trigger]
                is_long_within(number as i64, size) ==> held.is_within(size),
        { T::of_long(number, stored) };
    let size = match picked {
        Some(picked) => reader.read_picked(bytes, picked, places, convert, start)?,
        None => reader.read(bytes, places, convert, start)?,
    };
    proof {
        reveal(value_of_page);
        assert forall|i: int| 0 <= i < places.len() implies {
            &&& is_stored_as(
                value_of_page(
                    all,
                    ValueEncoding::DeltaBinaryPacked,
                    stored_as,
                    find_number(first as int, picked, i),
                ),
                (#[trigger] places[i]).held(),
                *column_type,
            )
            &&& places[i].is_within(size)
        } by {
            let number = find_number(first as int, picked, i) as nat;
            assert(is_converted(all, number, places[i], size, convert));
        }
    }
    Ok(size)
}

/// Reads the numbers for the rows at `picked`, where the first of them has the one at `first`.
/// Fails if there are less, or if one does not fit into the column.
pub fn read_picked_differences<T: HeldNumber>(
    reader: &mut DifferenceReader,
    values: &SplitBytes,
    stored_as: StoredAs<'_>,
    first: usize,
    picked: &[u32],
    places: &mut [T],
) -> (result: Result<(), UnaryError>)
    requires
        old(reader).is_in(values.bytes(), first as nat),
        T::is_number_for(*stored_as.column_type),
        0 < picked.len() == old(places).len(),
        is_ascending(picked@),
    ensures
        final(places).len() == old(places).len(),
        result is Ok ==> {
            &&& final(reader).is_in(
                values.bytes(),
                (first + (picked[picked.len() - 1] - picked[0]) + 1) as nat,
            )
            &&& are_found_numbers(
                final(places)@,
                values.bytes(),
                stored_as,
                first as int,
                Some(picked),
            )
            &&& do_all_fit(final(places)@, *stored_as.column_type)
        },
{
    let column_type = stored_as.column_type;
    let size = read_differences(reader, values, stored_as, first, Some(picked), places)?;
    if !T::do_sizes_fit(size, column_type) && !T::do_fit(places, column_type) {
        return Err(create_error("a decimal has more digits than its column can have"));
    }
    Ok(())
}

} // verus!
