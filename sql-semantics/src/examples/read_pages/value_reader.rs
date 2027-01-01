//! Goes through the values of a page. They are in the page, or it has the position of each in the
//! dictionary of its column.

#[cfg(verus_only)]
use super::held_values::ValueInColumn;
use super::page_values::{HeldValue, StoredAs, ValuePlace};
#[cfg(verus_only)]
use super::page_values::{are_picked_values_of, are_values_of, encoding_of, value_of_page};
use super::picked_positions::{are_nearly_all_picked, read_picked_positions};
use super::selected_rows::are_mostly_in_stretches;
#[cfg(verus_only)]
use crate::facts::row_bags::{is_ascending, positions_are_apart};
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
#[cfg(verus_only)]
use crate::pipeline::views::bytes_of_buffers;
use crate::scan::decoding::packed_numbers::MAX_WIDTH;
use crate::scan::decoding::split_bytes::SplitBytes;
use crate::scan::decoding::split_runs::SplitRunReader;
#[cfg(verus_only)]
use crate::scan::decoding::texts::{has_buffers_of, keeps_buffers};
use crate::scan::decoding::value_tables::ValueTable;
use crate::scan::page_encoding::ValueEncoding;
#[cfg(verus_only)]
use crate::scan::page_encoding::{after, encoded_value, page_positions};
#[cfg(verus_only)]
use crate::scan::stored_pages::buffer_bytes;
#[cfg(verus_only)]
use crate::sql::value::Value;
use bytes::Bytes;
use dispatch::UnaryError;
use dispatch::arrays::BitmapBuilder;
use parquet_engine::{PageBytes, PhysicalType};
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// Whether `dictionary` has the first values of a dictionary with these bytes.
pub open spec fn is_dictionary_of<T: ValueInColumn>(
    dictionary: Seq<T>,
    bytes: Seq<u8>,
    stored_as: StoredAs<'_>,
    buffers: Seq<Seq<u8>>,
) -> bool {
    are_values_of(dictionary, bytes, ValueEncoding::Plain, stored_as, 0, buffers)
}

/// How the values of `page` are stored, where `dictionary` are the bytes of the dictionary.
pub open spec fn encoding_with(page: PageBytes<'_>, dictionary: Seq<u8>) -> Option<ValueEncoding> {
    match page {
        PageBytes::Dictionary(_) => Some(ValueEncoding::Dictionary(dictionary)),
        _ => encoding_of(page),
    }
}

pub struct ValueReader {
    kind: ReaderKind,
    /// How many were read or left out.
    done: usize,
    physical_type: PhysicalType,
    encoding: Ghost<ValueEncoding>,
}

enum ReaderKind {
    Own(ValuePlace),
    /// The page has positions in a dictionary.
    Positions(SplitRunReader),
    /// The same, but it has no values.
    NoPositions,
}

impl ValueReader {
    /// Whether it is for `values`.
    pub closed spec fn is_in(&self, values: Seq<u8>) -> bool {
        match self.kind {
            ReaderKind::Own(place) => {
                &&& place.encoding() == self.encoding@
                &&& place.is_at(values, self.physical_type, self.done as nat)
            },
            ReaderKind::Positions(reader) => {
                &&& self.encoding@ is Dictionary
                &&& values.len() > 0
                &&& reader.is_in(values)
                &&& self.done <= page_positions(values).len()
                &&& reader.numbers_left(values) == page_positions(values).skip(self.done as int)
            },
            ReaderKind::NoPositions => self.encoding@ is Dictionary && self.done == 0,
        }
    }

    pub closed spec fn done(&self) -> nat {
        self.done as nat
    }

    pub closed spec fn encoding(&self) -> ValueEncoding {
        self.encoding@
    }

    pub closed spec fn physical_type(&self) -> PhysicalType {
        self.physical_type
    }

    pub fn get_physical_type(&self) -> (physical_type: PhysicalType)
        ensures
            physical_type == self.physical_type(),
    {
        self.physical_type
    }

    /// Starts with the first of `values`, which are those of `page`. If they are positions in a
    /// dictionary, that has the bytes `dictionary`.
    pub fn new(
        allocator: &mut SlabAllocator,
        page: PageBytes<'_>,
        values: &SplitBytes,
        physical_type: PhysicalType,
        row_count: usize,
        dictionary: Ghost<Seq<u8>>,
    ) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(reader) ==> {
                &&& reader.is_in(values.bytes())
                &&& reader.done() == 0
                &&& reader.physical_type() == physical_type
                &&& encoding_with(page, dictionary@) == Some(reader.encoding())
            },
    {
        let kind = if !matches!(page, PageBytes::Dictionary(_)) {
            ReaderKind::Own(ValuePlace::new(allocator, page, values, physical_type, row_count)?)
        } else {
            match values.find_buffer(0) {
                None => ReaderKind::NoPositions,
                Some((buffer, _)) => {
                    let width = buffer[0] as u32;
                    if width > MAX_WIDTH {
                        return Err(create_error("the positions of a page have too many bits"));
                    }
                    proof {
                        let all = values.bytes();
                        assert(all.subrange(0, buffer_bytes(*buffer).len() as int)[0] == all[0]);
                        assert(page_positions(all).skip(0) =~= page_positions(all));
                        assert(after(all, 1) =~= all.skip(1));
                    }
                    ReaderKind::Positions(SplitRunReader::new(values, 1, width)?)
                },
            }
        };
        Ok(
            ValueReader {
                kind,
                done: 0,
                physical_type,
                encoding: Ghost(encoding_with(page, dictionary@)->0),
            },
        )
    }

    /// Leaves out `count` values. Fails if a page with positions or texts has less.
    pub fn skip(&mut self, values: &SplitBytes, count: usize) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_in(values.bytes()),
        ensures
            final(self).encoding() == old(self).encoding(),
            final(self).physical_type() == old(self).physical_type(),
            result is Ok ==> {
                &&& final(self).is_in(values.bytes())
                &&& final(self).done() == old(self).done() + count
            },
    {
        let Some(done) = self.done.checked_add(count) else {
            return Err(create_error("a page has less values than rows"));
        };
        match &mut self.kind {
            ReaderKind::Own(place) => {
                place.skip(values, self.physical_type, self.done, count)?;
            },
            ReaderKind::Positions(reader) => {
                reader.skip_numbers(values, count)?;
                proof {
                    let all = page_positions(values.bytes());
                    assert(all.skip(self.done as int).skip(count as int) =~= all.skip(done as int));
                }
            },
            ReaderKind::NoPositions => {
                if count > 0 {
                    return Err(create_error("a page has no positions"));
                }
            },
        }
        self.done = done;
        Ok(())
    }

    /// Reads the next values, one for each place. The column also gets the `buffers` that it needs
    /// for them. Fails if there are less, or if a page has positions but there is no `dictionary`.
    pub fn read<T: HeldValue>(
        &mut self,
        values: &SplitBytes,
        column_type: &Type,
        dictionary: Option<&ValueTable<T>>,
        places: &mut [T],
        buffers: &mut Vec<Bytes>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_in(values.bytes()),
            T::is_for(*column_type),
            dictionary matches Some(dictionary) ==> {
                &&& dictionary.is_valid()
                &&& old(self).encoding() matches ValueEncoding::Dictionary(bytes)
                    ==> is_dictionary_of(
                    dictionary.values(),
                    bytes,
                    StoredAs { physical_type: old(self).physical_type(), column_type },
                    bytes_of_buffers(old(buffers)@),
                )
            },
        ensures
            final(places).len() == old(places).len(),
            final(self).encoding() == old(self).encoding(),
            final(self).physical_type() == old(self).physical_type(),
            result is Ok ==> {
                let buffers_after = bytes_of_buffers(final(buffers)@);
                &&& final(self).is_in(values.bytes())
                &&& final(self).done() == old(self).done() + final(places).len()
                &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
                &&& are_values_of(
                    final(places)@,
                    values.bytes(),
                    old(self).encoding(),
                    StoredAs { physical_type: old(self).physical_type(), column_type },
                    old(self).done() as int,
                    buffers_after,
                )
            },
    {
        let len = places.len();
        let Some(done) = self.done.checked_add(len) else {
            return Err(create_error("a page has less values than rows"));
        };
        let stored_as = StoredAs { physical_type: self.physical_type, column_type };
        proof {
            keeps_buffers(bytes_of_buffers(buffers@));
        }
        match &mut self.kind {
            ReaderKind::Own(place) => {
                T::read_values(place, values, stored_as, self.done, places, buffers)?;
            },
            ReaderKind::Positions(reader) => {
                let Some(dictionary) = dictionary else {
                    return Err(create_error("a dictionary is missing"));
                };
                dictionary.read_values(reader, values, places)?;
                proof {
                    let all = page_positions(values.bytes());
                    let first = self.done as int;
                    let left = all.skip(first);
                    assert(left.skip(len as int) =~= all.skip(done as int));
                    assert forall|i: int|
                        #![trigger places[i]]
                        0 <= i < len implies {
                        let value = value_of_page(
                            values.bytes(),
                            self.encoding@,
                            stored_as,
                            first + i,
                        );
                        value is Some && places[i].value_in(
                            *column_type,
                            bytes_of_buffers(buffers@),
                        ) == value
                    } by {
                        reveal(value_of_page);
                        assert(dictionary.has_value(left[i], places[i]));
                        assert(left[i] == all[first + i]);
                        assert(dictionary.values()[left[i] as int] == places[i]);
                    }
                }
            },
            ReaderKind::NoPositions => {
                if len > 0 {
                    return Err(create_error("a page has no positions"));
                }
            },
        }
        self.done = done;
        Ok(())
    }

    /// Whether it is known where each value is, without reading those before it. That would not help
    /// for booleans, as eight of them are read at once.
    pub fn can_find_each(&self) -> bool {
        match self.kind {
            ReaderKind::Own(ValuePlace::SameLength) => {
                !matches!(self.physical_type, PhysicalType::Boolean)
            },
            ReaderKind::Own(_) => false,
            ReaderKind::Positions(_) | ReaderKind::NoPositions => true,
        }
    }

    /// Whether `read_picked` can find each value without reading those before it, and takes less
    /// time for the rows at `picked` than reading all between them.
    pub fn can_pick<T: HeldValue>(
        &self,
        values: &SplitBytes,
        column_type: &Type,
        picked: &[u32],
    ) -> bool
        requires
            self.is_in(values.bytes()),
            T::is_for(*column_type),
            0 < picked.len(),
            is_ascending(picked@),
    {
        match &self.kind {
            ReaderKind::Own(place) => T::can_pick(place, self.physical_type, column_type, picked),
            ReaderKind::Positions(reader) => {
                let row_count = (picked[picked.len() - 1] - picked[0]) as usize + 1;
                if picked.len() <= row_count / 4 {
                    return true;
                }
                // Of short runs it takes longer to find out which rows they have than to read all,
                // but not if nearly all rows are picked. Long stretches are better read one after
                // the other.
                !reader.reader.has_short_runs(&reader.piece) || (are_nearly_all_picked(picked)
                    && !are_mostly_in_stretches(picked))
            },
            ReaderKind::NoPositions => true,
        }
    }

    /// Reads the values for the rows at `picked`, where the first of them has the next one, and
    /// leaves out those between them. If the page has positions, `dictionary` has the values, whose
    /// texts are in `buffers`. The column also gets the `buffers` that it needs for other texts.
    /// Fails if `can_pick` is false.
    pub fn read_picked<T: HeldValue>(
        &mut self,
        values: &SplitBytes,
        column_type: &Type,
        dictionary: Option<&ValueTable<T>>,
        picked: &[u32],
        places: &mut [T],
        buffers: &mut Vec<Bytes>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_in(values.bytes()),
            T::is_for(*column_type),
            0 < picked.len() == old(places).len(),
            is_ascending(picked@),
            dictionary matches Some(dictionary) ==> {
                &&& dictionary.is_valid()
                &&& old(self).encoding() matches ValueEncoding::Dictionary(bytes)
                    ==> is_dictionary_of(
                    dictionary.values(),
                    bytes,
                    StoredAs { physical_type: old(self).physical_type(), column_type },
                    bytes_of_buffers(old(buffers)@),
                )
            },
        ensures
            final(places).len() == old(places).len(),
            final(self).encoding() == old(self).encoding(),
            final(self).physical_type() == old(self).physical_type(),
            result is Ok ==> {
                let buffers_after = bytes_of_buffers(final(buffers)@);
                &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
                &&& final(self).is_in(values.bytes())
                &&& final(self).done() == old(self).done() + (picked[picked.len() - 1] - picked[0])
                    + 1
                &&& are_picked_values_of(
                    final(places)@,
                    values.bytes(),
                    old(self).encoding(),
                    StoredAs { physical_type: old(self).physical_type(), column_type },
                    old(self).done() as int,
                    picked@,
                    buffers_after,
                )
            },
    {
        proof {
            positions_are_apart(picked@, 0, picked.len() - 1);
        }
        let count = (picked[picked.len() - 1] - picked[0]) as usize + 1;
        let Some(done) = self.done.checked_add(count) else {
            return Err(create_error("a page has less values than rows"));
        };
        let stored_as = StoredAs { physical_type: self.physical_type, column_type };
        match &mut self.kind {
            ReaderKind::Own(place) => {
                T::read_picked_values(
                    place,
                    values,
                    stored_as,
                    self.done,
                    picked,
                    places,
                    buffers,
                )?;
            },
            ReaderKind::Positions(reader) => {
                let Some(dictionary) = dictionary else {
                    return Err(create_error("a dictionary is missing"));
                };
                read_picked_positions(dictionary, reader, values, picked, places)?;
                proof {
                    let buffers = bytes_of_buffers(buffers@);
                    keeps_buffers(buffers);
                    let all = page_positions(values.bytes());
                    let first = self.done as int;
                    let left = all.skip(first);
                    assert(left.skip(count as int) =~= all.skip(done as int));
                    assert forall|i: int|
                        #![trigger places[i]]
                        0 <= i < places.len() implies {
                        let value = value_of_page(
                            values.bytes(),
                            self.encoding@,
                            stored_as,
                            first + (picked[i] - picked[0]),
                        );
                        value is Some && places[i].value_in(*column_type, buffers) == value
                    } by {
                        reveal(value_of_page);
                        let row = picked[i] - picked[0];
                        positions_are_apart(picked@, 0, i);
                        positions_are_apart(picked@, i, picked.len() - 1);
                        assert(dictionary.has_value(left[row], places[i]));
                        assert(left[row] == all[first + row]);
                        assert(dictionary.values()[left[row] as int] == places[i]);
                    }
                }
            },
            ReaderKind::NoPositions => {
                return Err(create_error("a page has no positions"));
            },
        }
        self.done = done;
        Ok(())
    }

    /// Adds the next `count` values to `booleans`. Fails if there are less, or if they are not
    /// booleans. Nothing stores the positions of booleans in a dictionary.
    pub fn append_booleans(
        &mut self,
        values: &SplitBytes,
        booleans: &mut BitmapBuilder,
        count: usize,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_in(values.bytes()),
            old(booleans).values().len() + count <= old(booleans).capacity(),
        ensures
            final(self).encoding() == old(self).encoding(),
            final(self).physical_type() == old(self).physical_type(),
            final(booleans).capacity() == old(booleans).capacity(),
            result is Ok ==> {
                &&& final(self).is_in(values.bytes())
                &&& final(self).done() == old(self).done() + count
                &&& final(booleans).values().len() == old(booleans).values().len() + count
                &&& final(booleans).values().take(old(booleans).values().len() as int) == old(
                    booleans,
                ).values()
                &&& forall|i: int|
                    0 <= i < count ==> #[trigger] encoded_value(
                        values.bytes(),
                        old(self).encoding(),
                        old(self).physical_type(),
                        Type::Boolean,
                        (old(self).done() + i) as nat,
                    ) == Some(
                        Value::Boolean(final(booleans).values()[old(booleans).values().len() + i]),
                    )
            },
    {
        let Some(done) = self.done.checked_add(count) else {
            return Err(create_error("a page has less values than rows"));
        };
        let ReaderKind::Own(place) = &mut self.kind else {
            return Err(create_error("a column of booleans has a dictionary"));
        };
        place.append_booleans(values, self.physical_type, self.done, booleans, count)?;
        self.done = done;
        Ok(())
    }
}

} // verus!
