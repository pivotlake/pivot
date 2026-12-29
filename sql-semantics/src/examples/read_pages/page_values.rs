//! Reads the values that a page has one after the other, as many as there are places for them.

use super::held_values::{HeldNumber, ValueInColumn};
#[cfg(verus_only)]
use super::held_values::{fits, is_stored_as, read_held, value_of_long, value_of_short};
#[cfg(verus_only)]
use crate::facts::packed_bits::number_is_a_bit;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::bitmaps::is_bit_set;
use crate::pipeline::bytes::{read_u32, read_u64};
#[cfg(verus_only)]
use crate::pipeline::new_column::{has_mark, values_or_nulls};
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::ring_memory::{SlabValues, can_have_any_bits, group_ring_memory};
#[cfg(verus_only)]
use crate::pipeline::views::{
    a_text_stays_with_more_buffers, bytes_of_buffers, text_of_view, zero_is_an_empty_text,
};
use crate::pipeline::views::{create_binary_column, create_text_column};
use crate::scan::decoding::differences::read_numbers_from_differences;
use crate::scan::decoding::marks::append_booleans;
use crate::scan::decoding::page_parts::find_boolean_runs;
use crate::scan::decoding::runs::RunReader;
use crate::scan::decoding::signed_numbers::read_signed_number_at;
#[cfg(verus_only)]
use crate::scan::decoding::texts::{can_be_buffer, is_view_of, starts_after_lengths, with_buffer};
use crate::scan::decoding::texts::{
    read_texts, read_texts_after_lengths, skip_texts, skip_texts_after_lengths,
};
#[cfg(verus_only)]
use crate::scan::delta_encoding::numbers_from_differences;
#[cfg(verus_only)]
use crate::scan::page_encoding::{
    ValueEncoding, boolean_runs, encoded_value, numbers_in_runs, plain_value, text_start,
    value_of_bytes,
};
#[cfg(verus_only)]
use crate::sql::value::Value;
use arrow_array::ArrayRef;
use bytes::Bytes;
use dispatch::UnaryError;
use dispatch::arrays::{BitmapBuilder, SlabColumn};
use parquet_engine::{PageBytes, PhysicalType};
use planner::types::Type;
use vstd::prelude::*;
use vstd::slice::slice_subrange;
#[cfg(verus_only)]
use vstd::utf8::valid_utf8;

verus! {

broadcast use group_ring_memory;

/// What the values of a page are, and what to read them as.
#[derive(Clone, Copy)]
pub struct StoredAs<'a> {
    pub physical_type: PhysicalType,
    pub column_type: &'a Type,
}

/// The number that a column will have for the buffer with the values of a page, and the buffers
/// that it has already.
#[derive(Clone, Copy)]
pub struct PageBuffer {
    pub number: u32,
    pub earlier: Ghost<Seq<Seq<u8>>>,
}

impl PageBuffer {
    pub open spec fn can_have(&self, values: Seq<u8>) -> bool {
        can_be_buffer(self.earlier@, self.number as int, values)
    }

    /// The buffers of the column if it also needs that with `values`, and if not.
    pub open spec fn buffers(&self, values: Seq<u8>, is_needed: bool) -> Seq<Seq<u8>> {
        with_buffer(self.earlier@, self.number as int, values, is_needed)
    }
}

/// A type that columns are read as.
pub trait HeldValue: ValueInColumn {
    /// Reads the values from the one at `first` on, and returns whether the column needs the buffer
    /// with them. Fails if there are less than places.
    fn read_values(
        place: &mut ValuePlace,
        values: &[u8],
        stored_as: StoredAs<'_>,
        first: usize,
        places: &mut [Self],
        buffer: PageBuffer,
    ) -> (result: Result<bool, UnaryError>)
        requires
            old(place).is_at(values@, stored_as.physical_type, first as nat),
            Self::is_for(*stored_as.column_type),
            first + old(places).len() <= usize::MAX,
            buffer.can_have(values@),
        ensures
            final(places).len() == old(places).len(),
            final(place).encoding() == old(place).encoding(),
            result matches Ok(is_needed) ==> {
                &&& final(place).is_at(
                    values@,
                    stored_as.physical_type,
                    (first + final(places).len()) as nat,
                )
                &&& are_values_of(
                    final(places)@,
                    values@,
                    old(place).encoding(),
                    stored_as,
                    first as int,
                    buffer.buffers(values@, is_needed),
                )
            },
    ;

    /// What a row without a value has.
    fn create_zero() -> (zero: Self)
        ensures
            forall|buffers: Seq<Seq<u8>>| #[trigger] zero.can_be_unmarked(buffers),
    ;

    fn create_column(
        values: SlabColumn<Self>,
        buffers: Vec<Bytes>,
        marks: Option<BitmapBuilder>,
        column_type: &Type,
    ) -> (result: Result<ArrayRef, UnaryError>)
        requires
            Self::is_for(*column_type),
            0 < values.values().len() <= u32::MAX,
            marks matches Some(marks) ==> values.values().len() == marks.values().len(),
            forall|row: int|
                #![trigger values.values()[row]]
                0 <= row < values.values().len() ==> if has_mark(marks, row) {
                    can_be_read(
                        values.values()[row].value_in(*column_type, bytes_of_buffers(buffers@)),
                    )
                } else {
                    values.values()[row].can_be_unmarked(bytes_of_buffers(buffers@))
                },
        ensures
            result matches Ok(column) ==> {
                &&& column.values() == values_or_nulls(
                    values.values().map_values(
                        |value: Self| value.value_in(*column_type, bytes_of_buffers(buffers@))->0,
                    ),
                    marks,
                )
                &&& column.column_type() == *column_type
            },
    ;

    proof fn can_be_any_bits()
        ensures
            can_have_any_bits::<Self>(),
    ;

    /// A column can get more buffers.
    proof fn stays_with_more_buffers(self, buffers: Seq<Seq<u8>>, more: Seq<Seq<u8>>)
        ensures
            forall|column_type: Type|
                self.value_in(column_type, buffers) is Some ==> #[trigger] self.value_in(
                    column_type,
                    buffers + more,
                ) == self.value_in(column_type, buffers),
            self.can_be_unmarked(buffers) ==> self.can_be_unmarked(buffers + more),
    ;
}

/// Whether there is a value, and Arrow can hold it.
pub open spec fn can_be_read(value: Option<Value>) -> bool {
    match value {
        Some(Value::Text(text)) => valid_utf8(text),
        Some(_) => true,
        None => false,
    }
}

/// The value at `i` of those that a page has. The proofs of loops do not have to know what that is.
#[verifier::opaque]
pub open spec fn value_of_page(
    values: Seq<u8>,
    encoding: ValueEncoding,
    stored_as: StoredAs<'_>,
    i: int,
) -> Option<Value> {
    encoded_value(values, encoding, stored_as.physical_type, *stored_as.column_type, i as nat)
}

/// Whether `places` have the values that `values` have from the one at `first` on.
pub open spec fn are_values_of<T: ValueInColumn>(
    places: Seq<T>,
    values: Seq<u8>,
    encoding: ValueEncoding,
    stored_as: StoredAs<'_>,
    first: int,
    buffers: Seq<Seq<u8>>,
) -> bool {
    forall|i: int|
        #![trigger places[i]]
        0 <= i < places.len() ==> {
            let value = value_of_page(values, encoding, stored_as, first + i);
            value is Some && places[i].value_in(*stored_as.column_type, buffers) == value
        }
}

/// Where the next value of a page is, for each way to store them but as positions in a dictionary.
pub enum ValuePlace {
    /// Each value has the same number of bits.
    SameLength,
    /// Each text follows its length, and that of the next one is at this place.
    Texts(usize),
    /// The page starts with the lengths of all texts. The next text is at `next`.
    TextsAfterLengths { lengths: SlabColumn<u64>, next: usize },
    /// The bits of all integers of the page, which were stored as differences.
    Integers(SlabColumn<u64>),
    /// Booleans are stored as runs.
    Runs(RunReader),
}

impl ValuePlace {
    pub open spec fn encoding(&self) -> ValueEncoding {
        match self {
            ValuePlace::SameLength | ValuePlace::Texts(_) => ValueEncoding::Plain,
            ValuePlace::TextsAfterLengths { .. } => ValueEncoding::DeltaLengthByteArray,
            ValuePlace::Integers(_) => ValueEncoding::DeltaBinaryPacked,
            ValuePlace::Runs(_) => ValueEncoding::Rle,
        }
    }

    /// Whether this is where `values` have the one at `i`.
    pub open spec fn is_at(&self, values: Seq<u8>, physical_type: PhysicalType, i: nat) -> bool {
        match self {
            ValuePlace::SameLength => true,
            ValuePlace::Texts(next) => {
                &&& physical_type is ByteArray
                &&& next <= values.len()
                &&& text_start(values, i) == Some(*next as nat)
            },
            ValuePlace::TextsAfterLengths { lengths, next } => {
                &&& physical_type is ByteArray
                &&& starts_after_lengths(values, lengths.values(), i as int, *next as int)
            },
            ValuePlace::Integers(_) => self.has_integers_of(values),
            ValuePlace::Runs(reader) => {
                &&& physical_type is Boolean
                &&& reader.width() == 1
                &&& boolean_runs(values) matches Some(runs) && {
                    let booleans = numbers_in_runs(runs, 1);
                    &&& reader.is_in(runs)
                    &&& i <= booleans.len()
                    &&& reader.numbers_left(runs) == booleans.skip(i as int)
                }
            },
        }
    }

    /// Whether the integers are those of `values`, if there are any.
    pub open spec fn has_integers_of(&self, values: Seq<u8>) -> bool {
        self matches ValuePlace::Integers(integers) ==> (numbers_from_differences(
            values,
        ) matches Some((all, _)) && all == integers.values())
    }

    /// Whether any value can be read without the ones before it.
    pub open spec fn is_at_any(&self) -> bool {
        self is SameLength || self is Integers
    }

    /// Where the first value is in the values of `page`. Fails if they are stored in a way that
    /// their type cannot be, or as positions in a dictionary.
    pub fn new(
        allocator: &mut SlabAllocator,
        page: PageBytes<'_>,
        values: &[u8],
        physical_type: PhysicalType,
        row_count: usize,
    ) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(place) ==> {
                &&& place.is_at(values@, physical_type, 0)
                &&& encoding_of(page) == Some(place.encoding())
            },
    {
        match (page, physical_type) {
            (PageBytes::Plain(_), PhysicalType::ByteArray) => Ok(ValuePlace::Texts(0)),
            (PageBytes::Plain(_), _) => Ok(ValuePlace::SameLength),
            (PageBytes::DeltaBinaryPacked(_), _) => {
                let read = read_numbers_from_differences(allocator, values, row_count)?;
                Ok(ValuePlace::Integers(read.numbers))
            },
            (PageBytes::DeltaLengthByteArray(_), PhysicalType::ByteArray) => {
                let read = read_numbers_from_differences(allocator, values, row_count)?;
                if read.end > values.len() {
                    return Err(create_error("a page ends before the lengths of its texts do"));
                }
                Ok(ValuePlace::TextsAfterLengths { lengths: read.numbers, next: read.end })
            },
            (PageBytes::Rle(_), PhysicalType::Boolean) => {
                let runs = find_boolean_runs(values)?;
                proof {
                    let booleans = numbers_in_runs(runs@, 1);
                    assert(booleans.skip(0) =~= booleans);
                }
                Ok(ValuePlace::Runs(RunReader::new(runs, 1)))
            },
            _ => Err(create_error("a page has an encoding that its type cannot have")),
        }
    }

    /// Leaves out `count` values from the one at `first` on.
    pub fn skip(
        &mut self,
        values: &[u8],
        physical_type: PhysicalType,
        first: usize,
        count: usize,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_at(values@, physical_type, first as nat),
            first + count <= usize::MAX,
        ensures
            final(self).encoding() == old(self).encoding(),
            result is Ok ==> final(self).is_at(values@, physical_type, (first + count) as nat),
    {
        match self {
            ValuePlace::SameLength | ValuePlace::Integers(_) => {},
            ValuePlace::Texts(next) => {
                *next = skip_texts(values, *next, count, Ghost(first as int))?;
            },
            ValuePlace::TextsAfterLengths { lengths, next } => {
                *next = skip_texts_after_lengths(values, lengths.as_slice(), *next, first, count)?;
            },
            ValuePlace::Runs(reader) => {
                let runs = find_boolean_runs(values)?;
                reader.skip_numbers(runs, count)?;
                proof {
                    let booleans = numbers_in_runs(runs@, 1);
                    assert(booleans.skip(first as int).skip(count as int) =~= booleans.skip(
                        first + count,
                    ));
                }
            },
        }
        Ok(())
    }

    /// Adds the next `count` values to `booleans`, from the one at `first` on. Fails if there are
    /// less, or if they are not booleans.
    pub fn append_booleans(
        &mut self,
        values: &[u8],
        physical_type: PhysicalType,
        first: usize,
        booleans: &mut BitmapBuilder,
        count: usize,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_at(values@, physical_type, first as nat),
            first + count <= usize::MAX,
            old(booleans).values().len() + count <= old(booleans).capacity(),
        ensures
            final(self).encoding() == old(self).encoding(),
            final(booleans).capacity() == old(booleans).capacity(),
            result is Ok ==> {
                &&& final(self).is_at(values@, physical_type, (first + count) as nat)
                &&& final(booleans).values().len() == old(booleans).values().len() + count
                &&& final(booleans).values().take(old(booleans).values().len() as int) == old(
                    booleans,
                ).values()
                &&& forall|i: int|
                    0 <= i < count ==> #[trigger] encoded_value(
                        values@,
                        old(self).encoding(),
                        physical_type,
                        Type::Boolean,
                        (first + i) as nat,
                    ) == Some(
                        Value::Boolean(final(booleans).values()[old(booleans).values().len() + i]),
                    )
            },
    {
        hide(encoded_value);
        let ghost before = booleans.values();
        match self {
            ValuePlace::SameLength if matches!(physical_type, PhysicalType::Boolean) => {
                let end = first + count;
                if end / 8 > values.len() || end / 8 == values.len() && !end.is_multiple_of(8) {
                    return Err(create_error("a page has less booleans than values"));
                }
                booleans.append_bits(values, first, count);
                proof {
                    assert forall|i: int| 0 <= i < count implies #[trigger] encoded_value(
                        values@,
                        ValueEncoding::Plain,
                        physical_type,
                        Type::Boolean,
                        (first + i) as nat,
                    ) == Some(Value::Boolean(booleans.values()[before.len() + i])) by {
                        a_bit_is_a_boolean(values@, (first + i) as nat);
                    }
                }
            },
            ValuePlace::Runs(reader) => {
                let runs = find_boolean_runs(values)?;
                append_booleans(reader, runs, booleans, count)?;
                proof {
                    let all = numbers_in_runs(runs@, 1);
                    let left = all.skip(first as int);
                    assert(left.skip(count as int) =~= all.skip(first + count));
                    assert forall|i: int| 0 <= i < count implies #[trigger] encoded_value(
                        values@,
                        ValueEncoding::Rle,
                        physical_type,
                        Type::Boolean,
                        (first + i) as nat,
                    ) == Some(Value::Boolean(booleans.values()[before.len() + i])) by {
                        a_number_of_runs_is_a_boolean(values@, runs@, (first + i) as nat);
                        assert(left[i] == all[first + i]);
                    }
                }
            },
            _ => return Err(create_error("a column of booleans has other values")),
        }
        proof {
            assert(booleans.values().take(before.len() as int) =~= before);
        }
        Ok(())
    }
}

proof fn a_bit_is_a_boolean(values: Seq<u8>, i: nat)
    requires
        i < 8 * values.len(),
    ensures
        encoded_value(values, ValueEncoding::Plain, PhysicalType::Boolean, Type::Boolean, i)
            == Some(Value::Boolean(is_bit_set(values, i as int))),
{
    number_is_a_bit(values, i);
}

proof fn a_number_of_runs_is_a_boolean(values: Seq<u8>, runs: Seq<u8>, i: nat)
    requires
        boolean_runs(values) == Some(runs),
        i < numbers_in_runs(runs, 1).len(),
    ensures
        encoded_value(values, ValueEncoding::Rle, PhysicalType::Boolean, Type::Boolean, i) == Some(
            Value::Boolean(numbers_in_runs(runs, 1)[i as int] == 1),
        ),
{
}

/// How the values of a page with these bytes are stored. `None` if it has positions in a
/// dictionary, or cannot be read.
pub open spec fn encoding_of(page: PageBytes<'_>) -> Option<ValueEncoding> {
    match page {
        PageBytes::Plain(_) => Some(ValueEncoding::Plain),
        PageBytes::DeltaBinaryPacked(_) => Some(ValueEncoding::DeltaBinaryPacked),
        PageBytes::DeltaLengthByteArray(_) => Some(ValueEncoding::DeltaLengthByteArray),
        PageBytes::Rle(_) => Some(ValueEncoding::Rle),
        _ => None,
    }
}

/// How many numbers are read before it is checked whether they fit. They are still in the cache
/// then.
const NUMBERS_AT_ONCE: usize = 1024;

/// Reads numbers for `HeldValue::read_values`.
fn read_numbers<T: HeldNumber>(
    place: &ValuePlace,
    values: &[u8],
    stored_as: StoredAs<'_>,
    first: usize,
    places: &mut [T],
) -> (result: Result<(), UnaryError>)
    requires
        place.has_integers_of(values@),
        T::is_number_for(*stored_as.column_type),
        first + old(places).len() <= usize::MAX,
    ensures
        final(places).len() == old(places).len(),
        result is Ok ==> {
            &&& old(places).len() > 0 ==> place.is_at_any()
            &&& are_numbers_of(
                final(places)@,
                values@,
                place.encoding(),
                stored_as,
                first as int,
            )
            &&& do_all_fit(final(places)@, *stored_as.column_type)
        },
{
    let len = places.len();
    let mut done = 0;
    while done < len
        invariant
            done <= len == places.len() == old(places).len(),
            first + len <= usize::MAX,
            place.has_integers_of(values@),
            done > 0 ==> place.is_at_any(),
            T::is_number_for(*stored_as.column_type),
            are_numbers_of(
                places@.take(done as int),
                values@,
                place.encoding(),
                stored_as,
                first as int,
            ),
            do_all_fit(places@.take(done as int), *stored_as.column_type),
        decreases len - done,
    {
        let ghost before = places@;
        let count = if len - done < NUMBERS_AT_ONCE {
            len - done
        } else {
            NUMBERS_AT_ONCE
        };
        let (_, rest) = places.split_at_mut(done);
        let (next, _) = rest.split_at_mut(count);
        read_next_numbers(place, values, stored_as, first + done, next)?;
        if !T::do_fit(next, stored_as.column_type) {
            return Err(create_error("a decimal has more digits than its column can have"));
        }
        let ghost read = next@;
        done += count;
        proof {
            let all = places@.take(done as int);
            assert forall|i: int| 0 <= i < done implies all[i] == if i < done - count {
                before[i]
            } else {
                read[i - (done - count)]
            } by {}
            assert forall|i: int| 0 <= i < done implies #[trigger] fits(
                all[i].held(),
                *stored_as.column_type,
            ) by {
                if i < done - count {
                    assert(all[i] == before.take(done - count)[i]);
                }
            }
            assert forall|i: int| 0 <= i < done implies is_stored_as(
                value_of_page(values@, place.encoding(), stored_as, first + i),
                (#[trigger] all[i]).held(),
                *stored_as.column_type,
            ) by {
                if i < done - count {
                    assert(all[i] == before.take(done - count)[i]);
                } else {
                    let k = i - (done - count);
                    assert(all[i] == read[k]);
                    assert(first + (done - count) + k == first + i);
                }
            }
        }
    }
    proof {
        assert(places@.take(len as int) =~= places@);
    }
    Ok(())
}

pub open spec fn do_all_fit<T: HeldNumber>(numbers: Seq<T>, column_type: Type) -> bool {
    forall|i: int| 0 <= i < numbers.len() ==> fits((#[trigger] numbers[i]).held(), column_type)
}

/// Whether `places` have the numbers of `values` from the one at `first` on.
pub open spec fn are_numbers_of<T: HeldNumber>(
    places: Seq<T>,
    values: Seq<u8>,
    encoding: ValueEncoding,
    stored_as: StoredAs<'_>,
    first: int,
) -> bool {
    forall|i: int|
        0 <= i < places.len() ==> is_stored_as(
            value_of_page(values, encoding, stored_as, first + i),
            (#[trigger] places[i]).held(),
            *stored_as.column_type,
        )
}

/// The same as `read_numbers`, but does not check whether the numbers fit.
fn read_next_numbers<T: HeldNumber>(
    place: &ValuePlace,
    values: &[u8],
    stored_as: StoredAs<'_>,
    first: usize,
    places: &mut [T],
) -> (result: Result<(), UnaryError>)
    requires
        place.has_integers_of(values@),
    ensures
        final(places).len() == old(places).len(),
        result is Ok ==> place.is_at_any() && are_numbers_of(
            final(places)@,
            values@,
            place.encoding(),
            stored_as,
            first as int,
        ),
{
    reveal(value_of_page);
    let StoredAs { physical_type, column_type } = stored_as;
    let is_short = T::is_short(physical_type, column_type);
    let is_long = T::is_long(physical_type, column_type);
    match place {
        ValuePlace::SameLength => {
            if is_short {
                read_short_numbers(values, stored_as, first, places)
            } else if is_long {
                read_long_numbers(values, stored_as, first, places)
            } else if let PhysicalType::FixedLenByteArray(len) = physical_type {
                read_digits(values, len, stored_as, first, places)
            } else {
                Err(create_error("a column has values of another type than its own"))
            }
        },
        ValuePlace::Integers(integers) => {
            if integers.len() < first || integers.len() - first < places.len() {
                return Err(create_error("a page has less integers than values"));
            }
            let integers = slice_subrange(integers.as_slice(), first, first + places.len());
            if is_short && matches!(physical_type, PhysicalType::Int32) {
                for i in 0..places.len()
                    invariant
                        places.len() == old(places).len() == integers.len(),
                        physical_type is Int32,
                        T::is_short_in(physical_type, *column_type),
                        forall|earlier: int|
                            0 <= earlier < i ==> is_stored_as(
                                value_of_short(
                                    integers[earlier] as u32,
                                    physical_type,
                                    *column_type,
                                ),
                                (#[trigger] places[earlier]).held(),
                                *column_type,
                            ),
                {
                    places[i] = T::of_short(
                        integers[i] as u32,
                        Ghost((physical_type, *column_type)),
                    );
                }
                Ok(())
            } else if is_long && matches!(physical_type, PhysicalType::Int64) {
                for i in 0..places.len()
                    invariant
                        places.len() == old(places).len() == integers.len(),
                        physical_type is Int64,
                        T::is_long_in(physical_type, *column_type),
                        forall|earlier: int|
                            0 <= earlier < i ==> is_stored_as(
                                value_of_long(integers[earlier], physical_type, *column_type),
                                (#[trigger] places[earlier]).held(),
                                *column_type,
                            ),
                {
                    places[i] = T::of_long(integers[i], Ghost((physical_type, *column_type)));
                }
                Ok(())
            } else {
                Err(create_error("a column has integers but another type"))
            }
        },
        _ => Err(create_error("a column of numbers has other values")),
    }
}

/// Whether `places` have the values of `values`, which have one after the other.
spec fn are_plain_numbers<T: HeldNumber>(
    places: Seq<T>,
    values: Seq<u8>,
    stored_as: StoredAs<'_>,
    first: int,
) -> bool {
    forall|i: int|
        0 <= i < places.len() ==> is_stored_as(
            plain_value(
                values,
                stored_as.physical_type,
                *stored_as.column_type,
                (first + i) as nat,
            ),
            (#[trigger] places[i]).held(),
            *stored_as.column_type,
        )
}

/// Finds the bytes of the values from the one at `first` on, if each has `len` bytes.
fn find_bytes(values: &[u8], len: usize, first: usize, count: usize) -> (result: Result<
    &[u8],
    UnaryError,
>)
    requires
        len > 0,
    ensures
        result matches Ok(bytes) ==> {
            &&& bytes.len() == count * len
            &&& (first + count) * len <= values.len()
            &&& bytes@ == values@.subrange(first * len, (first + count) * len)
        },
{
    let there = values.len() / len;
    if there < first || there - first < count {
        return Err(create_error("a page has less values than rows"));
    }
    proof {
        assert(0 <= first * len <= (first + count) * len <= there * len <= values.len())
            by (nonlinear_arith)
            requires
                first + count <= there,
                there == values.len() as int / len as int,
                len > 0,
        ;
        assert((first + count) * len - first * len == count * len) by (nonlinear_arith);
    }
    Ok(slice_subrange(values, first * len, (first + count) * len))
}

fn read_short_numbers<T: HeldNumber>(
    values: &[u8],
    stored_as: StoredAs<'_>,
    first: usize,
    places: &mut [T],
) -> (result: Result<(), UnaryError>)
    requires
        T::is_short_in(stored_as.physical_type, *stored_as.column_type),
    ensures
        final(places).len() == old(places).len(),
        result is Ok ==> are_plain_numbers(final(places)@, values@, stored_as, first as int),
{
    let StoredAs { physical_type, column_type } = stored_as;
    let len = places.len();
    let bytes = find_bytes(values, 4, first, len)?;
    for i in 0..len
        invariant
            len == places.len() == old(places).len(),
            bytes.len() == 4 * len,
            bytes@ == values@.subrange(4 * first, 4 * (first + len)),
            4 * (first + len) <= values.len(),
            physical_type == stored_as.physical_type,
            column_type == stored_as.column_type,
            T::is_short_in(physical_type, *column_type),
            are_plain_numbers(places@.take(i as int), values@, stored_as, first as int),
    {
        let ghost before = places@;
        let bits = read_u32(bytes, 4 * i);
        places[i] = T::of_short(bits, Ghost((physical_type, *column_type)));
        proof {
            let start = 4 * (first + i);
            assert(bytes@.subrange(4 * i, 4 * i + 4) =~= values@.subrange(start, start + 4));
            assert forall|j: int| 0 <= j < i + 1 implies is_stored_as(
                plain_value(values@, physical_type, *column_type, (first + j) as nat),
                (#[trigger] places@.take(i + 1)[j]).held(),
                *column_type,
            ) by {
                if j < i {
                    assert(before.take(i as int)[j] == places@.take(i + 1)[j]);
                }
            }
        }
    }
    proof {
        assert(places@.take(len as int) =~= places@);
    }
    Ok(())
}

fn read_long_numbers<T: HeldNumber>(
    values: &[u8],
    stored_as: StoredAs<'_>,
    first: usize,
    places: &mut [T],
) -> (result: Result<(), UnaryError>)
    requires
        T::is_long_in(stored_as.physical_type, *stored_as.column_type),
    ensures
        final(places).len() == old(places).len(),
        result is Ok ==> are_plain_numbers(final(places)@, values@, stored_as, first as int),
{
    let StoredAs { physical_type, column_type } = stored_as;
    let len = places.len();
    let bytes = find_bytes(values, 8, first, len)?;
    for i in 0..len
        invariant
            len == places.len() == old(places).len(),
            bytes.len() == 8 * len,
            bytes@ == values@.subrange(8 * first, 8 * (first + len)),
            8 * (first + len) <= values.len(),
            physical_type == stored_as.physical_type,
            column_type == stored_as.column_type,
            T::is_long_in(physical_type, *column_type),
            are_plain_numbers(places@.take(i as int), values@, stored_as, first as int),
    {
        let ghost before = places@;
        let bits = read_u64(bytes, 8 * i);
        places[i] = T::of_long(bits, Ghost((physical_type, *column_type)));
        proof {
            let start = 8 * (first + i);
            assert(bytes@.subrange(8 * i, 8 * i + 8) =~= values@.subrange(start, start + 8));
            assert forall|j: int| 0 <= j < i + 1 implies is_stored_as(
                plain_value(values@, physical_type, *column_type, (first + j) as nat),
                (#[trigger] places@.take(i + 1)[j]).held(),
                *column_type,
            ) by {
                if j < i {
                    assert(before.take(i as int)[j] == places@.take(i + 1)[j]);
                }
            }
        }
    }
    proof {
        assert(places@.take(len as int) =~= places@);
    }
    Ok(())
}

/// Reads decimals that have `digits_len` bytes each, where the first one is the most significant.
fn read_digits<T: HeldNumber>(
    values: &[u8],
    digits_len: usize,
    stored_as: StoredAs<'_>,
    first: usize,
    places: &mut [T],
) -> (result: Result<(), UnaryError>)
    requires
        stored_as.physical_type == PhysicalType::FixedLenByteArray(digits_len),
    ensures
        final(places).len() == old(places).len(),
        result is Ok ==> are_plain_numbers(final(places)@, values@, stored_as, first as int),
{
    let column_type = stored_as.column_type;
    if digits_len == 0 || digits_len > 16 {
        return Err(create_error("a decimal has more bytes than one can have"));
    }
    let len = places.len();
    let bytes = find_bytes(values, digits_len, first, len)?;
    for i in 0..len
        invariant
            len == places.len() == old(places).len(),
            0 < digits_len <= 16,
            bytes.len() == len * digits_len,
            (first + len) * digits_len <= values.len(),
            bytes@ == values@.subrange(first * digits_len, (first + len) * digits_len),
            stored_as.physical_type == PhysicalType::FixedLenByteArray(digits_len),
            column_type == stored_as.column_type,
            are_plain_numbers(places@.take(i as int), values@, stored_as, first as int),
    {
        let ghost before = places@;
        proof {
            assert(0 <= i * digits_len && i * digits_len + digits_len <= len * digits_len)
                by (nonlinear_arith)
                requires
                    i < len,
            ;
            assert((first + i) * digits_len == first * digits_len + i * digits_len)
                by (nonlinear_arith);
            assert((first + len) * digits_len == first * digits_len + len * digits_len)
                by (nonlinear_arith);
        }
        let start = i * digits_len;
        let digits = read_signed_number_at(bytes, start, digits_len);
        let Some(value) = T::of_digits(digits, column_type) else {
            return Err(create_error("a decimal has more digits than its column can have"));
        };
        places[i] = value;
        proof {
            let at = (first + i) * digits_len;
            assert(bytes@.subrange(start as int, start + digits_len) =~= values@.subrange(
                at,
                at + digits_len,
            ));
            assert forall|j: int| 0 <= j < i + 1 implies is_stored_as(
                plain_value(
                    values@,
                    stored_as.physical_type,
                    *column_type,
                    (first + j) as nat,
                ),
                (#[trigger] places@.take(i + 1)[j]).held(),
                *column_type,
            ) by {
                if j < i {
                    assert(before.take(i as int)[j] == places@.take(i + 1)[j]);
                }
            }
        }
    }
    proof {
        assert(places@.take(len as int) =~= places@);
    }
    Ok(())
}

impl ValueInColumn for u128 {
    open spec fn value_in(self, column_type: Type, buffers: Seq<Seq<u8>>) -> Option<Value> {
        match text_of_view(self, buffers) {
            Some(text) => value_of_bytes(text, column_type),
            None => None,
        }
    }

    open spec fn can_be_unmarked(self, buffers: Seq<Seq<u8>>) -> bool {
        text_of_view(self, buffers) is Some
    }

    open spec fn is_for(column_type: Type) -> bool {
        column_type is Utf8 || column_type is Binary
    }
}

/// Texts, and values of any bytes.
impl HeldValue for u128 {
    fn read_values(
        place: &mut ValuePlace,
        values: &[u8],
        stored_as: StoredAs<'_>,
        first: usize,
        places: &mut [u128],
        buffer: PageBuffer,
    ) -> Result<bool, UnaryError> {
        reveal(value_of_page);
        let (end, is_needed) = match place {
            ValuePlace::Texts(next) => {
                let read = read_texts(
                    values,
                    *next,
                    places,
                    buffer.number,
                    Ghost(first as int),
                    buffer.earlier,
                )?;
                *next = read.0;
                read
            },
            ValuePlace::TextsAfterLengths { lengths, next } => {
                let read = read_texts_after_lengths(
                    values,
                    lengths.as_slice(),
                    *next,
                    places,
                    buffer.number,
                    first,
                    buffer.earlier,
                )?;
                *next = read.0;
                read
            },
            _ => return Err(create_error("a column of texts has other values")),
        };
        Ok(is_needed)
    }

    fn create_zero() -> u128 {
        proof {
            assert forall|buffers: Seq<Seq<u8>>| #[trigger] 0u128.can_be_unmarked(buffers) by {
                zero_is_an_empty_text(buffers);
            }
        }
        0
    }

    fn create_column(
        values: SlabColumn<u128>,
        buffers: Vec<Bytes>,
        marks: Option<BitmapBuilder>,
        column_type: &Type,
    ) -> Result<ArrayRef, UnaryError> {
        let ghost expected = values_or_nulls(
            values.values().map_values(
                |view: u128| view.value_in(*column_type, bytes_of_buffers(buffers@))->0,
            ),
            marks,
        );
        let column = if let Type::Utf8 = column_type {
            create_text_column(values, buffers, marks)
        } else {
            create_binary_column(values, buffers, marks)
        };
        proof {
            assert(column.values() =~= expected);
        }
        Ok(column)
    }

    proof fn can_be_any_bits() {
    }

    proof fn stays_with_more_buffers(self, buffers: Seq<Seq<u8>>, more: Seq<Seq<u8>>) {
        if text_of_view(self, buffers) is Some {
            a_text_stays_with_more_buffers(self, buffers, more);
        }
    }
}

} // verus!
/// Numbers of these types are read the same way.
macro_rules! hold_numbers {
    ($($number:ident)+) => {
        $(verus! {

        impl ValueInColumn for $number {
            open spec fn value_in(
                self,
                column_type: Type,
                buffers: Seq<Seq<u8>>,
            ) -> Option<Value> {
                if fits(self.held(), column_type) {
                    Some(read_held(self.held(), column_type))
                } else {
                    None
                }
            }

            open spec fn can_be_unmarked(self, buffers: Seq<Seq<u8>>) -> bool {
                true
            }

            open spec fn is_for(column_type: Type) -> bool {
                <$number as HeldNumber>::is_number_for(column_type)
            }
        }

        impl HeldValue for $number {
            fn read_values(
                place: &mut ValuePlace,
                values: &[u8],
                stored_as: StoredAs<'_>,
                first: usize,
                places: &mut [$number],
                buffer: PageBuffer,
            ) -> Result<bool, UnaryError> {
                read_numbers(place, values, stored_as, first, places)?;
                Ok(false)
            }

            fn create_zero() -> $number {
                HeldNumber::create_number_zero()
            }

            fn create_column(
                values: SlabColumn<$number>,
                buffers: Vec<Bytes>,
                marks: Option<BitmapBuilder>,
                column_type: &Type,
            ) -> Result<ArrayRef, UnaryError> {
                let ghost expected = values_or_nulls(
                    values.values().map_values(
                        |number: $number|
                            number.value_in(*column_type, bytes_of_buffers(buffers@))->0,
                    ),
                    marks,
                );
                let column = HeldNumber::create_number_column(values, marks, column_type)?;
                proof {
                    assert(column.values() =~= expected);
                }
                Ok(column)
            }

            proof fn can_be_any_bits() {
                broadcast use group_ring_memory;

            }

            proof fn stays_with_more_buffers(self, buffers: Seq<Seq<u8>>, more: Seq<Seq<u8>>) {
            }
        }

        } // verus!
        )+
    };
}

hold_numbers! { i8 i16 i32 i64 u8 u16 u32 u64 i128 f32 f64 }
