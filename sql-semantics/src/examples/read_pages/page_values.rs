//! Reads the values that a page has one after the other, as many as there are places for them.

use super::held_values::{HeldNumber, ValueInColumn};
#[cfg(verus_only)]
use super::held_values::{fits, is_stored_as, read_held, value_of_long, value_of_short};
use super::picked_numbers::{can_pick_numbers, read_picked_numbers};
use super::selected_rows::have_long_stretches;
use super::text_stretches::read_text_stretches;
use super::texts_after_lengths::TextsAfterLengths;
#[cfg(verus_only)]
use crate::facts::packed_bits::number_is_a_bit;
#[cfg(verus_only)]
use crate::facts::row_bags::is_ascending;
#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::bitmaps::is_bit_set;
use crate::pipeline::blocks::write_block;
#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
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
use crate::scan::decoding::differences::DifferenceReader;
#[cfg(verus_only)]
use crate::scan::decoding::differences::is_converted;
use crate::scan::decoding::marks::append_booleans;
use crate::scan::decoding::page_parts::find_boolean_runs;
use crate::scan::decoding::picked_texts::are_few_picked;
use crate::scan::decoding::pieces::{BytesToRead, Piece};
use crate::scan::decoding::runs::RunReader;
#[cfg(verus_only)]
use crate::scan::decoding::signed_numbers::is_long_within;
use crate::scan::decoding::signed_numbers::read_signed_number_at;
use crate::scan::decoding::split_bytes::SplitBytes;
#[cfg(verus_only)]
use crate::scan::decoding::split_bytes::is_part_at;
#[cfg(verus_only)]
use crate::scan::decoding::texts::{has_buffers_of, is_view_of, keeps_buffers};
use crate::scan::decoding::texts::{read_texts, skip_texts};
use crate::scan::numbers_in_place::NumbersInPlace;
#[cfg(verus_only)]
use crate::scan::page_encoding::{
    ValueEncoding, boolean_runs, encoded_value, numbers_in_runs, plain_value, text_start,
    value_of_bytes,
};
#[cfg(verus_only)]
use crate::scan::stored_pages::buffer_bytes;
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

/// A type that columns are read as.
pub trait HeldValue: ValueInColumn {
    /// Reads the values from the one at `first` on. The column also gets the `buffers` that it
    /// needs for them. Fails if there are less than places.
    fn read_values(
        place: &mut ValuePlace,
        values: &SplitBytes,
        stored_as: StoredAs<'_>,
        first: usize,
        places: &mut [Self],
        buffers: &mut Vec<Bytes>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(place).is_at(values.bytes(), stored_as.physical_type, first as nat),
            Self::is_for(*stored_as.column_type),
            first + old(places).len() <= usize::MAX,
        ensures
            final(places).len() == old(places).len(),
            final(place).encoding() == old(place).encoding(),
            result is Ok ==> {
                let buffers_after = bytes_of_buffers(final(buffers)@);
                &&& final(place).is_at(
                    values.bytes(),
                    stored_as.physical_type,
                    (first + final(places).len()) as nat,
                )
                &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
                &&& are_values_of(
                    final(places)@,
                    values.bytes(),
                    old(place).encoding(),
                    stored_as,
                    first as int,
                    buffers_after,
                )
            },
    ;

    /// The first `count` values in `buffer` where they are, if a page has them in the form of this
    /// type. The column needs no other buffers for them.
    fn find_values_in_place(
        buffer: &Bytes,
        stored_as: StoredAs<'_>,
        count: usize,
    ) -> (found: Option<NumbersInPlace<Self>>)
        ensures
            found matches Some(values) ==> {
                &&& values.values().len() == count
                &&& are_values_of(
                    values.values(),
                    buffer_bytes(*buffer),
                    ValueEncoding::Plain,
                    stored_as,
                    0,
                    seq![],
                )
            },
    ;

    /// Whether `read_picked_values` can read the values of a page that has the next one at `place`,
    /// and takes less time for the rows at `picked` than reading all between them.
    fn can_pick(
        place: &ValuePlace,
        physical_type: PhysicalType,
        column_type: &Type,
        picked: &[u32],
    ) -> bool
        requires
            Self::is_for(*column_type),
            0 < picked.len(),
            is_ascending(picked@),
    ;

    /// Reads the values for the rows at `picked`, where the first of them has the one at `first`,
    /// and leaves out those between them. The column also gets the `buffers` that it needs for
    /// them. Fails if a value can only be found by reading those before it.
    fn read_picked_values(
        place: &mut ValuePlace,
        values: &SplitBytes,
        stored_as: StoredAs<'_>,
        first: usize,
        picked: &[u32],
        places: &mut [Self],
        buffers: &mut Vec<Bytes>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(place).is_at(values.bytes(), stored_as.physical_type, first as nat),
            Self::is_for(*stored_as.column_type),
            0 < picked.len() == old(places).len(),
            is_ascending(picked@),
            first + (picked[picked.len() - 1] - picked[0]) < usize::MAX,
        ensures
            final(places).len() == old(places).len(),
            final(place).encoding() == old(place).encoding(),
            result is Ok ==> {
                let buffers_after = bytes_of_buffers(final(buffers)@);
                &&& final(place).is_at(
                    values.bytes(),
                    stored_as.physical_type,
                    (first + (picked[picked.len() - 1] - picked[0]) + 1) as nat,
                )
                &&& has_buffers_of(buffers_after, bytes_of_buffers(old(buffers)@))
                &&& are_picked_values_of(
                    final(places)@,
                    values.bytes(),
                    old(place).encoding(),
                    stored_as,
                    first as int,
                    picked@,
                    buffers_after,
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

/// Whether `places` have the values that `values` have for the rows at `picked`, where the first of
/// these has the one at `first`.
pub open spec fn are_picked_values_of<T: ValueInColumn>(
    places: Seq<T>,
    values: Seq<u8>,
    encoding: ValueEncoding,
    stored_as: StoredAs<'_>,
    first: int,
    picked: Seq<u32>,
    buffers: Seq<Seq<u8>>,
) -> bool {
    forall|i: int|
        #![trigger places[i]]
        0 <= i < places.len() ==> {
            let value = value_of_page(
                values,
                encoding,
                stored_as,
                first + (picked[i] - picked[0]),
            );
            value is Some && places[i].value_in(*stored_as.column_type, buffers) == value
        }
}

/// Where the next value of a page is, for each way to store them but as positions in a dictionary.
pub enum ValuePlace {
    /// Each value has the same number of bits.
    SameLength,
    /// Each text follows its length, and that of the next one is at this place.
    Texts(usize),
    /// The page starts with the lengths of all texts.
    TextsAfterLengths(TextsAfterLengths),
    /// Integers are stored as the differences between them.
    Integers(DifferenceReader),
    /// Booleans are stored as runs.
    Runs(RunReader),
}

impl ValuePlace {
    pub open spec fn encoding(&self) -> ValueEncoding {
        match self {
            ValuePlace::SameLength | ValuePlace::Texts(_) => ValueEncoding::Plain,
            ValuePlace::TextsAfterLengths(_) => ValueEncoding::DeltaLengthByteArray,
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
                &&& text_start(values, i) == Some(*next as nat)
            },
            ValuePlace::TextsAfterLengths(texts) => {
                &&& physical_type is ByteArray
                &&& texts.is_at(values, i as int)
            },
            ValuePlace::Integers(reader) => reader.is_in(values, i),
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

    /// Where the first value is in the values of `page`. Fails if they are stored in a way that
    /// their type cannot be, or as positions in a dictionary.
    pub fn new(
        allocator: &mut SlabAllocator,
        page: PageBytes<'_>,
        values: &SplitBytes,
        physical_type: PhysicalType,
        row_count: usize,
    ) -> (result: Result<Self, UnaryError>)
        ensures
            result matches Ok(place) ==> {
                &&& place.is_at(values.bytes(), physical_type, 0)
                &&& encoding_of(page) == Some(place.encoding())
            },
    {
        match (page, physical_type) {
            (PageBytes::Plain(_), PhysicalType::ByteArray) => Ok(ValuePlace::Texts(0)),
            (PageBytes::Plain(_), _) => Ok(ValuePlace::SameLength),
            (PageBytes::DeltaBinaryPacked(_), _) => {
                Ok(ValuePlace::Integers(DifferenceReader::new(BytesToRead::Split(values))?))
            },
            (PageBytes::DeltaLengthByteArray(_), PhysicalType::ByteArray) => {
                let texts = TextsAfterLengths::new(allocator, values, row_count)?;
                Ok(ValuePlace::TextsAfterLengths(texts))
            },
            (PageBytes::Rle(_), PhysicalType::Boolean) => {
                let runs = find_boolean_runs(values.get_only_buffer()?)?;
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
        values: &SplitBytes,
        physical_type: PhysicalType,
        first: usize,
        count: usize,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_at(values.bytes(), physical_type, first as nat),
            first + count <= usize::MAX,
        ensures
            final(self).encoding() == old(self).encoding(),
            result is Ok ==> final(self).is_at(
                values.bytes(),
                physical_type,
                (first + count) as nat,
            ),
    {
        match self {
            ValuePlace::SameLength => {},
            ValuePlace::Integers(reader) => {
                reader.skip(BytesToRead::Split(values), count, Ghost(first as nat))?;
            },
            ValuePlace::Texts(next) => {
                *next = skip_texts(values, *next, count, Ghost(first as int))?;
            },
            ValuePlace::TextsAfterLengths(texts) => {
                texts.skip(values, first, count)?;
            },
            ValuePlace::Runs(reader) => {
                let runs = find_boolean_runs(values.get_only_buffer()?)?;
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
        values: &SplitBytes,
        physical_type: PhysicalType,
        first: usize,
        booleans: &mut BitmapBuilder,
        count: usize,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_at(values.bytes(), physical_type, first as nat),
            first + count <= usize::MAX,
            old(booleans).values().len() + count <= old(booleans).capacity(),
        ensures
            final(self).encoding() == old(self).encoding(),
            final(booleans).capacity() == old(booleans).capacity(),
            result is Ok ==> {
                &&& final(self).is_at(values.bytes(), physical_type, (first + count) as nat)
                &&& final(booleans).values().len() == old(booleans).values().len() + count
                &&& final(booleans).values().take(old(booleans).values().len() as int) == old(
                    booleans,
                ).values()
                &&& forall|i: int|
                    0 <= i < count ==> #[trigger] encoded_value(
                        values.bytes(),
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
        let values: &[u8] = values.get_only_buffer()?;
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

/// Reads numbers for `HeldValue::read_values`.
fn read_numbers<T: HeldNumber>(
    place: &mut ValuePlace,
    values: &SplitBytes,
    stored_as: StoredAs<'_>,
    first: usize,
    places: &mut [T],
) -> (result: Result<(), UnaryError>)
    requires
        old(place).is_at(values.bytes(), stored_as.physical_type, first as nat),
        T::is_number_for(*stored_as.column_type),
        first + old(places).len() <= usize::MAX,
    ensures
        final(places).len() == old(places).len(),
        final(place).encoding() == old(place).encoding(),
        result is Ok ==> {
            &&& final(place).is_at(
                values.bytes(),
                stored_as.physical_type,
                (first + final(places).len()) as nat,
            )
            &&& are_numbers_of(
                final(places)@,
                values.bytes(),
                old(place).encoding(),
                stored_as,
                first as int,
            )
            &&& do_all_fit(final(places)@, *stored_as.column_type)
        },
{
    let column_type = stored_as.column_type;
    let size = read_next_numbers(place, values, stored_as, first, places)?;
    if !T::do_sizes_fit(size, column_type) && !T::do_fit(places, column_type) {
        return Err(create_error("a decimal has more digits than its column can have"));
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

pub open spec fn are_all_within<T: HeldNumber>(numbers: Seq<T>, size: u64) -> bool {
    forall|i: int| 0 <= i < numbers.len() ==> (#[trigger] numbers[i]).is_within(size)
}

/// The same as `read_numbers`, but does not check whether the numbers fit. Returns a size that all
/// of them are within.
fn read_next_numbers<T: HeldNumber>(
    place: &mut ValuePlace,
    values: &SplitBytes,
    stored_as: StoredAs<'_>,
    first: usize,
    places: &mut [T],
) -> (result: Result<u64, UnaryError>)
    requires
        old(place).is_at(values.bytes(), stored_as.physical_type, first as nat),
    ensures
        final(places).len() == old(places).len(),
        final(place).encoding() == old(place).encoding(),
        result matches Ok(size) ==> {
            &&& are_all_within(final(places)@, size)
            &&& final(place).is_at(
                values.bytes(),
                stored_as.physical_type,
                (first + final(places).len()) as nat,
            )
            &&& are_numbers_of(
                final(places)@,
                values.bytes(),
                old(place).encoding(),
                stored_as,
                first as int,
            )
        },
{
    reveal(value_of_page);
    let StoredAs { physical_type, column_type } = stored_as;
    let is_short = T::is_short(physical_type, column_type);
    let is_long = T::is_long(physical_type, column_type);
    match place {
        ValuePlace::SameLength => read_plain_numbers(values, stored_as, first, places),
        ValuePlace::Integers(reader) => {
            let first = Ghost(first as nat);
            let stored = Ghost((physical_type, *column_type));
            if is_short && matches!(physical_type, PhysicalType::Int32) {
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
                let _size = reader.read(BytesToRead::Split(values), places, convert, first)?;
                proof {
                    assert forall|i: int| 0 <= i < places.len() implies is_stored_as(
                        value_of_page(values.bytes(), place.encoding(), stored_as, first@ + i),
                        (#[trigger] places[i]).held(),
                        *column_type,
                    ) by {
                        let bytes = values.bytes();
                        assert(is_converted(bytes, (first@ + i) as nat, places[i], _size, convert));
                    }
                }
            } else if is_long && matches!(physical_type, PhysicalType::Int64) {
                let convert = |number: u64| -> (held: T)
                    requires
                        T::is_long_in(stored@.0, stored@.1),
                    ensures
                        is_stored_as(
                            value_of_long(number, stored@.0, stored@.1),
                            held.held(),
                            stored@.1,
                        ),
                        forall|size: u64| #[trigger]
                            is_long_within(number as i64, size) ==> held.is_within(size),
                    { T::of_long(number, stored) };
                let size = reader.read(BytesToRead::Split(values), places, convert, first)?;
                proof {
                    assert forall|i: int| 0 <= i < places.len() implies {
                        &&& is_stored_as(
                            value_of_page(values.bytes(), place.encoding(), stored_as, first@ + i),
                            (#[trigger] places[i]).held(),
                            *column_type,
                        )
                        &&& places[i].is_within(size)
                    } by {
                        let bytes = values.bytes();
                        assert(is_converted(bytes, (first@ + i) as nat, places[i], size, convert));
                    }
                }
                return Ok(size);
            } else {
                return Err(create_error("a column has integers but another type"));
            }
            proof {
                assert forall|i: int| 0 <= i < places.len() implies (
                #[trigger] places[i]).is_within(u64::MAX) by {
                    places[i].all_are_within_the_largest();
                }
            }
            Ok(u64::MAX)
        },
        _ => Err(create_error("a column of numbers has other values")),
    }
}

/// How many bytes each value of a page has that stores them one after the other. `None` if it is
/// not always the same number of whole bytes.
fn find_value_len(physical_type: PhysicalType) -> (len: Option<usize>)
    ensures
        len matches Some(len) ==> len > 0 && len_of_value(physical_type) == len,
{
    match physical_type {
        PhysicalType::Int32 | PhysicalType::Float => Some(4),
        PhysicalType::Int64 | PhysicalType::Double => Some(8),
        PhysicalType::FixedLenByteArray(len) if len > 0 => Some(len),
        _ => None,
    }
}

pub open spec fn len_of_value(physical_type: PhysicalType) -> nat {
    match physical_type {
        PhysicalType::Int32 | PhysicalType::Float => 4,
        PhysicalType::Int64 | PhysicalType::Double => 8,
        PhysicalType::FixedLenByteArray(len) => len as nat,
        _ => 0,
    }
}

/// A part of the values that starts with the one at `first` has the same ones from there on.
pub proof fn a_part_has_the_same_values(
    values: Seq<u8>,
    part: Seq<u8>,
    physical_type: PhysicalType,
    column_type: Type,
    first: nat,
    i: nat,
)
    requires
        len_of_value(physical_type) > 0,
        is_part_at(values, part, (first * len_of_value(physical_type)) as int),
        (i + 1) * len_of_value(physical_type) <= part.len(),
    ensures
        plain_value(part, physical_type, column_type, i) == plain_value(
            values,
            physical_type,
            column_type,
            first + i,
        ),
{
    let len = len_of_value(physical_type) as int;
    let start = (first + i) * len;
    assert(start == first * len + i * len && (i + 1) * len == i * len + len && 0 <= i * len)
        by (nonlinear_arith)
        requires
            start == (first + i) * len,
            0 < len,
            0 <= i,
    ;
    assert(part.subrange(i * len, i * len + len) =~= values.subrange(start, start + len));
}

/// Reads numbers that `values` have one after the other. Returns a size that all of them are
/// within.
fn read_plain_numbers<T: HeldNumber>(
    values: &SplitBytes,
    stored_as: StoredAs<'_>,
    first: usize,
    places: &mut [T],
) -> (result: Result<u64, UnaryError>)
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(size) ==> {
            &&& are_plain_numbers(final(places)@, values.bytes(), stored_as, first as int)
            &&& are_all_within(final(places)@, size)
        },
{
    let StoredAs { physical_type, column_type } = stored_as;
    let ghost all = values.bytes();
    let count = places.len();
    let Some(len) = find_value_len(physical_type) else {
        return Err(create_error("a column has values of another type than its own"));
    };
    let byte_count = values.count_bytes()?;
    let there = byte_count / len;
    if there < first || there - first < count {
        return Err(create_error("a page has less values than rows"));
    }
    let mut piece = Piece::create_empty();
    let mut size = 0;
    let mut done = 0;
    while done < count
        invariant
            piece.is_of(all),
            all == values.bytes(),
            0 < len == len_of_value(physical_type),
            physical_type == stored_as.physical_type,
            column_type == stored_as.column_type,
            done <= count == places.len() == old(places).len(),
            byte_count == all.len(),
            first + count <= there == byte_count as nat / len as nat,
            are_plain_numbers(places@.take(done as int), all, stored_as, first as int),
            are_all_within(places@.take(done as int), size),
        decreases count - done,
    {
        proof {
            assert((first + done) * len + len <= there * len <= all.len()) by (nonlinear_arith)
                requires
                    first + done + 1 <= there,
                    there == all.len() as int / len as int,
                    len > 0,
            ;
        }
        let start = (first + done) * len;
        piece.go_to(BytesToRead::Split(values), start, len)?;
        let part = piece.get_from(start, Ghost(all));
        let in_part = part.len() / len;
        let here = if in_part < count - done {
            in_part
        } else {
            count - done
        };
        proof {
            assert(0 < in_part && in_part * len <= part.len()) by (nonlinear_arith)
                requires
                    in_part == part.len() as int / len as int,
                    0 < len <= part.len(),
            ;
        }
        let ghost before = places@;
        let ghost size_before = size;
        let (_, rest) = places.split_at_mut(done);
        let (places_here, _) = rest.split_at_mut(here);
        let size_here = read_numbers_of_piece(part, stored_as, places_here)?;
        size |= size_here;
        proof {
            assert(size_before <= size && size_here <= size) by (bit_vector)
                requires
                    size == size_before | size_here,
            ;
            assert forall|i: int| 0 <= i < done + here implies {
                let place = #[trigger] places@.take(done + here)[i];
                &&& place.is_within(size)
                &&& is_stored_as(
                    plain_value(all, physical_type, *column_type, (first + i) as nat),
                    place.held(),
                    *column_type,
                )
            } by {
                if i < done {
                    assert(places[i] == before.take(done as int)[i]);
                    places[i].is_within_a_larger_one(size_before, size);
                } else {
                    let k = i - done;
                    assert(places[i] == places_here[k]);
                    places[i].is_within_a_larger_one(size_here, size);
                    assert((k + 1) * len <= in_part * len) by (nonlinear_arith)
                        requires
                            k + 1 <= in_part,
                    ;
                    a_part_has_the_same_values(
                        all,
                        part@,
                        physical_type,
                        *column_type,
                        (first + done) as nat,
                        k as nat,
                    );
                }
            }
        }
        done += here;
    }
    proof {
        assert(places@.take(count as int) =~= places@);
    }
    Ok(size)
}

/// The same for the first numbers of `bytes`, which are in one piece.
fn read_numbers_of_piece<T: HeldNumber>(
    bytes: &[u8],
    stored_as: StoredAs<'_>,
    places: &mut [T],
) -> (result: Result<u64, UnaryError>)
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(size) ==> {
            &&& are_plain_numbers(final(places)@, bytes@, stored_as, 0)
            &&& are_all_within(final(places)@, size)
        },
{
    let StoredAs { physical_type, column_type } = stored_as;
    let is_short = T::is_short(physical_type, column_type);
    let is_long = T::is_long(physical_type, column_type);
    let has_limit = matches!(column_type, Type::Decimal { .. });
    if is_short && has_limit {
        read_short_numbers::<T, true>(bytes, stored_as, 0, places)
    } else if is_short {
        read_short_numbers::<T, false>(bytes, stored_as, 0, places)
    } else if is_long && has_limit {
        read_long_numbers::<T, true>(bytes, stored_as, 0, places)
    } else if is_long {
        read_long_numbers::<T, false>(bytes, stored_as, 0, places)
    } else if let PhysicalType::FixedLenByteArray(len) = physical_type {
        read_digits_of_len(bytes, len, stored_as, 0, places)
    } else {
        Err(create_error("a column has values of another type than its own"))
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
pub fn find_bytes(values: &[u8], len: usize, first: usize, count: usize) -> (result: Result<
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

fn read_short_numbers<T: HeldNumber, const HAS_LIMIT: bool>(
    values: &[u8],
    stored_as: StoredAs<'_>,
    first: usize,
    places: &mut [T],
) -> (result: Result<u64, UnaryError>)
    requires
        T::is_short_in(stored_as.physical_type, *stored_as.column_type),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(size) ==> {
            &&& are_plain_numbers(final(places)@, values@, stored_as, first as int)
            &&& are_all_within(final(places)@, size)
        },
{
    let StoredAs { physical_type, column_type } = stored_as;
    let len = places.len();
    let bytes = find_bytes(values, 4, first, len)?;
    let mut size = if HAS_LIMIT {
        0
    } else {
        u64::MAX
    };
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
            are_all_within(places@.take(i as int), size),
            HAS_LIMIT || size == u64::MAX,
    {
        let ghost before = places@;
        let bits = read_u32(bytes, 4 * i);
        let number = T::of_short(bits, Ghost((physical_type, *column_type)));
        let ghost earlier_size = size;
        if HAS_LIMIT {
            size = number.add_to_size(size);
        }
        places[i] = number;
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
            assert forall|j: int| 0 <= j < i + 1 implies (#[trigger] places@.take(
                i + 1,
            )[j]).is_within(size) by {
                if j < i {
                    assert(before.take(i as int)[j].is_within(earlier_size));
                } else {
                    number.all_are_within_the_largest();
                }
            }
        }
    }
    proof {
        assert(places@.take(len as int) =~= places@);
    }
    Ok(size)
}

/// How many numbers are read together if there is a limit for them.
const NUMBERS_AT_ONCE: usize = 8;

/// Whether `number` is the one at `i` of those in `bytes`, which have 8 bytes each.
pub open spec fn is_long_number<T: HeldNumber>(
    number: T,
    bytes: Seq<u8>,
    i: int,
    stored: (PhysicalType, Type),
) -> bool {
    let bits = number_of(bytes.subrange(8 * i, 8 * i + 8)) as u64;
    is_stored_as(value_of_long(bits, stored.0, stored.1), number.held(), stored.1)
}

#[inline(always)]
pub fn read_long_number<T: HeldNumber>(
    bytes: &[u8],
    i: usize,
    stored: Ghost<(PhysicalType, Type)>,
) -> (number: T)
    requires
        T::is_long_in(stored@.0, stored@.1),
        8 * i + 8 <= bytes.len(),
    ensures
        is_long_number(number, bytes@, i as int, stored@),
{
    T::of_long(read_u64(bytes, 8 * i), stored)
}

/// The same for numbers that have 4 bytes each.
pub open spec fn is_short_number<T: HeldNumber>(
    number: T,
    bytes: Seq<u8>,
    i: int,
    stored: (PhysicalType, Type),
) -> bool {
    let bits = number_of(bytes.subrange(4 * i, 4 * i + 4)) as u32;
    is_stored_as(value_of_short(bits, stored.0, stored.1), number.held(), stored.1)
}

#[inline(always)]
pub fn read_short_number<T: HeldNumber>(
    bytes: &[u8],
    i: usize,
    stored: Ghost<(PhysicalType, Type)>,
) -> (number: T)
    requires
        T::is_short_in(stored@.0, stored@.1),
        4 * i + 4 <= bytes.len(),
    ensures
        is_short_number(number, bytes@, i as int, stored@),
{
    T::of_short(read_u32(bytes, 4 * i), stored)
}

/// Reads as many of the numbers in `bytes` as there are in whole groups. Returns a size that all of
/// them are within. Each place of a group has a size of its own, so that the compiler can read and
/// check several numbers at once.
fn read_groups_of_long_numbers<T: HeldNumber>(
    bytes: &[u8],
    places: &mut [T],
    stored: Ghost<(PhysicalType, Type)>,
) -> (size: u64)
    requires
        T::is_long_in(stored@.0, stored@.1),
        bytes.len() == 8 * old(places).len(),
    ensures
        final(places).len() == old(places).len(),
        forall|i: int|
            0 <= i < final(places).len() / NUMBERS_AT_ONCE * NUMBERS_AT_ONCE ==> {
                &&& is_long_number(#[trigger] final(places)[i], bytes@, i, stored@)
                &&& final(places)[i].is_within(size)
            },
{
    let group_count = places.len() / NUMBERS_AT_ONCE;
    let mut sizes = [0u64;NUMBERS_AT_ONCE];
    for group in 0..group_count
        invariant
            T::is_long_in(stored@.0, stored@.1),
            bytes.len() == 8 * places.len(),
            places.len() == old(places).len(),
            group_count == places@.len() / NUMBERS_AT_ONCE as nat,
            forall|i: int|
                0 <= i < group * NUMBERS_AT_ONCE ==> {
                    &&& is_long_number(#[trigger] places[i], bytes@, i, stored@)
                    &&& places[i].is_within(sizes[i % NUMBERS_AT_ONCE as int])
                },
    {
        let start = group * NUMBERS_AT_ONCE;
        let block: [T; NUMBERS_AT_ONCE] = [
            read_long_number(bytes, start, stored),
            read_long_number(bytes, start + 1, stored),
            read_long_number(bytes, start + 2, stored),
            read_long_number(bytes, start + 3, stored),
            read_long_number(bytes, start + 4, stored),
            read_long_number(bytes, start + 5, stored),
            read_long_number(bytes, start + 6, stored),
            read_long_number(bytes, start + 7, stored),
        ];
        let ghost earlier = places@;
        let ghost earlier_sizes = sizes;
        sizes =
        [
            block[0].add_to_size(sizes[0]),
            block[1].add_to_size(sizes[1]),
            block[2].add_to_size(sizes[2]),
            block[3].add_to_size(sizes[3]),
            block[4].add_to_size(sizes[4]),
            block[5].add_to_size(sizes[5]),
            block[6].add_to_size(sizes[6]),
            block[7].add_to_size(sizes[7]),
        ];
        write_block(places, start, block);
        proof {
            assert forall|i: int| 0 <= i < (group + 1) * NUMBERS_AT_ONCE implies {
                &&& is_long_number(#[trigger] places[i], bytes@, i, stored@)
                &&& places[i].is_within(sizes[i % NUMBERS_AT_ONCE as int])
            } by {
                let in_group = i % NUMBERS_AT_ONCE as int;
                if i < start {
                    assert(places[i] == earlier[i]);
                    assert(earlier[i].is_within(earlier_sizes[in_group]));
                } else {
                    assert(in_group == i - start);
                    assert(places[i] == block[in_group]);
                }
            }
        }
    }
    let mut size = 0;
    for i in 0..NUMBERS_AT_ONCE
        invariant
            forall|earlier: int| 0 <= earlier < i ==> #[trigger] sizes[earlier] <= size,
    {
        let larger = size | sizes[i];
        proof {
            let own_size = sizes[i as int];
            assert(size <= larger && own_size <= larger) by (bit_vector)
                requires
                    larger == size | own_size,
            ;
        }
        size = larger;
    }
    proof {
        assert forall|i: int| 0 <= i < group_count * NUMBERS_AT_ONCE implies (
        #[trigger] places[i]).is_within(size) by {
            places[i].is_within_a_larger_one(sizes[i % NUMBERS_AT_ONCE as int], size);
        }
    }
    size
}

fn read_long_numbers<T: HeldNumber, const HAS_LIMIT: bool>(
    values: &[u8],
    stored_as: StoredAs<'_>,
    first: usize,
    places: &mut [T],
) -> (result: Result<u64, UnaryError>)
    requires
        T::is_long_in(stored_as.physical_type, *stored_as.column_type),
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(size) ==> {
            &&& are_plain_numbers(final(places)@, values@, stored_as, first as int)
            &&& are_all_within(final(places)@, size)
        },
{
    let StoredAs { physical_type, column_type } = stored_as;
    let len = places.len();
    let bytes = find_bytes(values, 8, first, len)?;
    let stored = Ghost((physical_type, *column_type));
    let (done, mut size) = if HAS_LIMIT {
        let in_groups = len / NUMBERS_AT_ONCE * NUMBERS_AT_ONCE;
        (in_groups, read_groups_of_long_numbers(bytes, places, stored))
    } else {
        (0, u64::MAX)
    };
    proof {
        assert forall|i: int| 0 <= i < done implies {
            let place = #[trigger] places@.take(done as int)[i];
            &&& place.is_within(size)
            &&& is_stored_as(
                plain_value(values@, physical_type, *column_type, (first + i) as nat),
                place.held(),
                *column_type,
            )
        } by {
            let start = 8 * (first + i);
            assert(is_long_number(places[i], bytes@, i, stored@));
            assert(bytes@.subrange(8 * i, 8 * i + 8) =~= values@.subrange(start, start + 8));
        }
    }
    for i in done..len
        invariant
            len == places.len() == old(places).len(),
            bytes.len() == 8 * len,
            bytes@ == values@.subrange(8 * first, 8 * (first + len)),
            8 * (first + len) <= values.len(),
            physical_type == stored_as.physical_type,
            column_type == stored_as.column_type,
            T::is_long_in(physical_type, *column_type),
            stored@ == (physical_type, *column_type),
            are_plain_numbers(places@.take(i as int), values@, stored_as, first as int),
            are_all_within(places@.take(i as int), size),
            HAS_LIMIT || size == u64::MAX,
    {
        let ghost before = places@;
        let bits = read_u64(bytes, 8 * i);
        let number = T::of_long(bits, stored);
        let ghost earlier_size = size;
        if HAS_LIMIT {
            size = number.add_to_size(size);
        }
        places[i] = number;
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
            assert forall|j: int| 0 <= j < i + 1 implies (#[trigger] places@.take(
                i + 1,
            )[j]).is_within(size) by {
                if j < i {
                    assert(before.take(i as int)[j].is_within(earlier_size));
                } else {
                    number.all_are_within_the_largest();
                }
            }
        }
    }
    proof {
        assert(places@.take(len as int) =~= places@);
    }
    Ok(size)
}

/// Reads decimals that have `LEN` bytes each, where the first one is the most significant. The
/// compiler knows how to shift each of them, because `LEN` is a constant.
fn read_digits<T: HeldNumber, const LEN: usize>(
    values: &[u8],
    stored_as: StoredAs<'_>,
    first: usize,
    places: &mut [T],
) -> (result: Result<u64, UnaryError>)
    requires
        stored_as.physical_type == PhysicalType::FixedLenByteArray(LEN),
        T::are_digits_in(*stored_as.column_type),
        0 < LEN <= 16,
    ensures
        final(places).len() == old(places).len(),
        result matches Ok(size) ==> {
            &&& are_plain_numbers(final(places)@, values@, stored_as, first as int)
            &&& are_all_within(final(places)@, size)
        },
{
    let ghost column_type = *stored_as.column_type;
    let len = places.len();
    let bytes = find_bytes(values, LEN, first, len)?;
    let mut size = 0;
    for i in 0..len
        invariant
            len == places.len() == old(places).len(),
            0 < LEN <= 16,
            bytes.len() == len * LEN,
            (first + len) * LEN <= values.len(),
            bytes@ == values@.subrange(first * LEN, (first + len) * LEN),
            stored_as.physical_type == PhysicalType::FixedLenByteArray(LEN),
            column_type == stored_as.column_type,
            T::are_digits_in(column_type),
            are_plain_numbers(places@.take(i as int), values@, stored_as, first as int),
            are_all_within(places@.take(i as int), size),
    {
        let ghost before = places@;
        proof {
            assert(0 <= i * LEN && i * LEN + LEN <= len * LEN) by (nonlinear_arith)
                requires
                    i < len,
            ;
            assert((first + i) * LEN == first * LEN + i * LEN) by (nonlinear_arith);
            assert((first + len) * LEN == first * LEN + len * LEN) by (nonlinear_arith);
        }
        let start = i * LEN;
        let digits = read_signed_number_at(bytes, start, LEN);
        let Some(value) = T::of_digits(digits, Ghost(column_type)) else {
            return Err(create_error("a decimal has more digits than its column can have"));
        };
        let ghost earlier_size = size;
        size = value.add_to_size(size);
        places[i] = value;
        proof {
            let at = (first + i) * LEN;
            assert(bytes@.subrange(start as int, start + LEN) =~= values@.subrange(at, at + LEN));
            assert forall|j: int| 0 <= j < i + 1 implies is_stored_as(
                plain_value(values@, stored_as.physical_type, column_type, (first + j) as nat),
                (#[trigger] places@.take(i + 1)[j]).held(),
                column_type,
            ) by {
                if j < i {
                    assert(before.take(i as int)[j] == places@.take(i + 1)[j]);
                }
            }
            assert forall|j: int| 0 <= j < i + 1 implies (#[trigger] places@.take(
                i + 1,
            )[j]).is_within(size) by {
                if j < i {
                    assert(before.take(i as int)[j].is_within(earlier_size));
                }
            }
        }
    }
    proof {
        assert(places@.take(len as int) =~= places@);
    }
    Ok(size)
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
        values: &SplitBytes,
        stored_as: StoredAs<'_>,
        first: usize,
        places: &mut [u128],
        buffers: &mut Vec<Bytes>,
    ) -> Result<(), UnaryError> {
        reveal(value_of_page);
        match place {
            ValuePlace::Texts(next) => {
                *next = read_texts(values, *next, places, buffers, Ghost(first as int))?;
            },
            ValuePlace::TextsAfterLengths(texts) => {
                texts.read(values, first, places, buffers)?;
            },
            _ => return Err(create_error("a column of texts has other values")),
        }
        Ok(())
    }

    fn find_values_in_place(
        buffer: &Bytes,
        stored_as: StoredAs<'_>,
        count: usize,
    ) -> Option<NumbersInPlace<Self>> {
        None
    }

    fn can_pick(
        place: &ValuePlace,
        physical_type: PhysicalType,
        column_type: &Type,
        picked: &[u32],
    ) -> bool {
        match place {
            ValuePlace::Texts(_) => have_long_stretches(picked),
            ValuePlace::TextsAfterLengths(_) => are_few_picked(picked),
            _ => false,
        }
    }

    fn read_picked_values(
        place: &mut ValuePlace,
        values: &SplitBytes,
        stored_as: StoredAs<'_>,
        first: usize,
        picked: &[u32],
        places: &mut [u128],
        buffers: &mut Vec<Bytes>,
    ) -> Result<(), UnaryError> {
        reveal(value_of_page);
        match place {
            ValuePlace::Texts(next) => {
                *next = read_text_stretches(values, *next, picked, places, buffers, first)?;
            },
            ValuePlace::TextsAfterLengths(texts) => {
                texts.read_picked(values, first, picked, places, buffers)?;
            },
            _ => return Err(create_error("a column of texts has other values")),
        }
        Ok(())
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

macro_rules! read_digits_with_constant_len {
    ($($len:literal)+) => {
        verus! {

        /// `read_digits` for a length that is only known while the query runs.
        fn read_digits_of_len<T: HeldNumber>(
            values: &[u8],
            digits_len: usize,
            stored_as: StoredAs<'_>,
            first: usize,
            places: &mut [T],
        ) -> (result: Result<u64, UnaryError>)
            requires
                stored_as.physical_type == PhysicalType::FixedLenByteArray(digits_len),
            ensures
                final(places).len() == old(places).len(),
                result matches Ok(size) ==> {
                    &&& are_plain_numbers(final(places)@, values@, stored_as, first as int)
                    &&& are_all_within(final(places)@, size)
                },
        {
            if !T::are_digits(stored_as.column_type) {
                return Err(create_error("a column has values of another type than its own"));
            }
            match digits_len {
                $($len => read_digits::<T, $len>(values, stored_as, first, places),)+
                _ => Err(create_error("a decimal has more bytes than one can have")),
            }
        }

        } // verus!
    };
}

read_digits_with_constant_len! {
    1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16
}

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
                values: &SplitBytes,
                stored_as: StoredAs<'_>,
                first: usize,
                places: &mut [$number],
                buffers: &mut Vec<Bytes>,
            ) -> Result<(), UnaryError> {
                proof {
                    keeps_buffers(bytes_of_buffers(buffers@));
                }
                read_numbers(place, values, stored_as, first, places)
            }

            fn find_values_in_place(
                buffer: &Bytes,
                stored_as: StoredAs<'_>,
                count: usize,
            ) -> Option<NumbersInPlace<Self>> {
                let StoredAs { physical_type, column_type } = stored_as;
                let found = <$number as HeldNumber>::find_numbers_in_place(
                    buffer,
                    count,
                    physical_type,
                    column_type,
                );
                proof {
                    reveal(value_of_page);
                    if found is Some {
                        let numbers = found->0.values();
                        let bytes = buffer_bytes(*buffer);
                        let encoding = ValueEncoding::Plain;
                        assert forall|i: int|
                            #![trigger numbers[i]]
                            0 <= i < numbers.len() implies {
                            let value = value_of_page(bytes, encoding, stored_as, 0 + i);
                            value is Some && numbers[i].value_in(*column_type, seq![]) == value
                        } by {
                            let value = plain_value(bytes, physical_type, *column_type, i as nat);
                            assert(value == Some(read_held(numbers[i].held(), *column_type)));
                        }
                    }
                }
                found
            }

            fn can_pick(
                place: &ValuePlace,
                physical_type: PhysicalType,
                column_type: &Type,
                picked: &[u32],
            ) -> bool {
                matches!(place, ValuePlace::SameLength) && can_pick_numbers::<$number>(
                    StoredAs { physical_type, column_type },
                    picked,
                )
            }

            fn read_picked_values(
                place: &mut ValuePlace,
                values: &SplitBytes,
                stored_as: StoredAs<'_>,
                first: usize,
                picked: &[u32],
                places: &mut [$number],
                buffers: &mut Vec<Bytes>,
            ) -> Result<(), UnaryError> {
                proof {
                    keeps_buffers(bytes_of_buffers(buffers@));
                }
                if !matches!(place, ValuePlace::SameLength) {
                    return Err(create_error("numbers of a page have to be read in their order"));
                }
                read_picked_numbers(values, stored_as, first, picked, places)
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
