//! Goes through the values of a page. They are in the page, or it has the position of each in the
//! dictionary of its column.

#[cfg(verus_only)]
use super::held_values::ValueInColumn;
use super::page_values::{HeldValue, PageBuffer, StoredAs, ValuePlace};
#[cfg(verus_only)]
use super::page_values::{are_values_of, encoding_of, value_of_page};
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabValues;
use crate::scan::decoding::packed_numbers::MAX_WIDTH;
use crate::scan::decoding::runs::RunReader;
use crate::scan::decoding::value_tables::ValueTable;
use crate::scan::decoding::varints::skip_bytes;
use crate::scan::page_encoding::ValueEncoding;
#[cfg(verus_only)]
use crate::scan::page_encoding::{encoded_value, page_positions};
#[cfg(verus_only)]
use crate::sql::value::Value;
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
    Positions(RunReader),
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
                &&& reader.is_in(values.skip(1))
                &&& self.done <= page_positions(values).len()
                &&& reader.numbers_left(values.skip(1)) == page_positions(values).skip(
                    self.done as int,
                )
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
        values: &[u8],
        physical_type: PhysicalType,
        row_count: usize,
        dictionary: Ghost<Seq<u8>>,
    ) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(reader) ==> {
                &&& reader.is_in(values@)
                &&& reader.done() == 0
                &&& reader.physical_type() == physical_type
                &&& encoding_with(page, dictionary@) == Some(reader.encoding())
            },
    {
        let kind = if !matches!(page, PageBytes::Dictionary(_)) {
            ReaderKind::Own(ValuePlace::new(allocator, page, values, physical_type, row_count)?)
        } else if values.is_empty() {
            ReaderKind::NoPositions
        } else {
            let width = values[0] as u32;
            if width > MAX_WIDTH {
                return Err(create_error("the positions of a page have too many bits"));
            }
            proof {
                assert(page_positions(values@).skip(0) =~= page_positions(values@));
            }
            ReaderKind::Positions(RunReader::new(skip_bytes(values, 1), width))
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
    pub fn skip(&mut self, values: &[u8], count: usize) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_in(values@),
        ensures
            final(self).encoding() == old(self).encoding(),
            final(self).physical_type() == old(self).physical_type(),
            result is Ok ==> {
                &&& final(self).is_in(values@)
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
                reader.skip_numbers(skip_bytes(values, 1), count)?;
                proof {
                    let all = page_positions(values@);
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

    /// Reads the next values, one for each place, and returns whether the column needs the buffer
    /// with them. Fails if there are less, or if a page has positions but there is no `dictionary`.
    pub fn read<T: HeldValue>(
        &mut self,
        values: &[u8],
        column_type: &Type,
        dictionary: Option<&ValueTable<T>>,
        places: &mut [T],
        buffer: PageBuffer,
    ) -> (result: Result<bool, UnaryError>)
        requires
            old(self).is_in(values@),
            T::is_for(*column_type),
            buffer.can_have(values@),
            dictionary matches Some(dictionary) ==> {
                &&& dictionary.is_valid()
                &&& old(self).encoding() matches ValueEncoding::Dictionary(bytes)
                    ==> is_dictionary_of(
                    dictionary.values(),
                    bytes,
                    StoredAs { physical_type: old(self).physical_type(), column_type },
                    buffer.earlier@,
                )
            },
        ensures
            final(places).len() == old(places).len(),
            final(self).encoding() == old(self).encoding(),
            final(self).physical_type() == old(self).physical_type(),
            result matches Ok(is_needed) ==> {
                &&& final(self).is_in(values@)
                &&& final(self).done() == old(self).done() + final(places).len()
                &&& are_values_of(
                    final(places)@,
                    values@,
                    old(self).encoding(),
                    StoredAs { physical_type: old(self).physical_type(), column_type },
                    old(self).done() as int,
                    buffer.buffers(values@, is_needed),
                )
            },
    {
        let len = places.len();
        let Some(done) = self.done.checked_add(len) else {
            return Err(create_error("a page has less values than rows"));
        };
        let stored_as = StoredAs { physical_type: self.physical_type, column_type };
        let is_needed = match &mut self.kind {
            ReaderKind::Own(place) => {
                T::read_values(place, values, stored_as, self.done, places, buffer)?
            },
            ReaderKind::Positions(reader) => {
                let Some(dictionary) = dictionary else {
                    return Err(create_error("a dictionary is missing"));
                };
                dictionary.read_values(reader, skip_bytes(values, 1), places)?;
                proof {
                    let all = page_positions(values@);
                    let first = self.done as int;
                    let left = all.skip(first);
                    assert(left.skip(len as int) =~= all.skip(done as int));
                    assert forall|i: int|
                        #![trigger places[i]]
                        0 <= i < len implies {
                        let value = value_of_page(values@, self.encoding@, stored_as, first + i);
                        value is Some && places[i].value_in(*column_type, buffer.earlier@) == value
                    } by {
                        reveal(value_of_page);
                        assert(dictionary.has_value(left[i], places[i]));
                        assert(left[i] == all[first + i]);
                        assert(dictionary.values()[left[i] as int] == places[i]);
                    }
                }
                false
            },
            ReaderKind::NoPositions => {
                if len > 0 {
                    return Err(create_error("a page has no positions"));
                }
                false
            },
        };
        self.done = done;
        Ok(is_needed)
    }

    /// Adds the next `count` values to `booleans`. Fails if there are less, or if they are not
    /// booleans. Nothing stores the positions of booleans in a dictionary.
    pub fn append_booleans(
        &mut self,
        values: &[u8],
        booleans: &mut BitmapBuilder,
        count: usize,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_in(values@),
            old(booleans).values().len() + count <= old(booleans).capacity(),
        ensures
            final(self).encoding() == old(self).encoding(),
            final(self).physical_type() == old(self).physical_type(),
            final(booleans).capacity() == old(booleans).capacity(),
            result is Ok ==> {
                &&& final(self).is_in(values@)
                &&& final(self).done() == old(self).done() + count
                &&& final(booleans).values().len() == old(booleans).values().len() + count
                &&& final(booleans).values().take(old(booleans).values().len() as int) == old(
                    booleans,
                ).values()
                &&& forall|i: int|
                    0 <= i < count ==> #[trigger] encoded_value(
                        values@,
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
