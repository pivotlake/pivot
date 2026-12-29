//! Columns whose values have other values in them: structs, lists and maps.
//!
//! Arrow keeps the inner values in columns of their own. These are read like any other column,
//! and can be nested too. A variant also has values in it, but those have no types of their own.
//! `Batch::read_extract` reads what is at a path of one, as any type.

#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::bitmaps::is_bit_set;
#[cfg(verus_only)]
use crate::sql::value::Value;
#[cfg(not(verus_only))]
use arrow_array::Array;
use arrow_array::ArrayRef;
#[cfg(not(verus_only))]
use arrow_array::cast::AsArray;
#[cfg(not(verus_only))]
use arrow_buffer::{NullBuffer, OffsetBuffer};
#[cfg(verus_only)]
use planner::expression::read_struct_field;
#[cfg(verus_only)]
use planner::types::Type;
use std::ops::Range;
use vstd::prelude::*;

verus! {

/// Which rows of a column are NULL. It can be of any type.
#[verifier::external_body]
pub struct NullRows {
    #[cfg(not(verus_only))]
    nulls: Option<NullBuffer>,
    #[cfg(not(verus_only))]
    row_count: usize,
}

impl View for NullRows {
    type V = Seq<bool>;

    uninterp spec fn view(&self) -> Seq<bool>;
}

impl NullRows {
    #[verifier::external_body]
    pub fn new(column: &ArrayRef) -> (null_rows: Self)
        ensures
            null_rows@ == column.values().map_values(|value: Value| value is Null),
    {
        trusted_body!(NullRows { nulls: column.nulls().cloned(), row_count: column.len() })
    }

    #[verifier::external_body]
    pub fn contains(&self, row: u32) -> (is_null: bool)
        requires
            row < self@.len(),
        ensures
            is_null == self@[row as int],
    {
        trusted_body!(self.nulls.as_ref().is_some_and(|nulls| nulls.is_null(row as usize)))
    }

    /// Whether at least one row is NULL.
    #[verifier::external_body]
    pub fn contains_any(&self) -> (is_any_null: bool)
        ensures
            is_any_null == exists|row: int| 0 <= row < self@.len() && #[trigger] self@[row],
    {
        trusted_body!(self.nulls.as_ref().is_some_and(|nulls| nulls.null_count() > 0))
    }

    /// Sets the bit of each row that is not NULL. The other bits stay as they are.
    #[verifier::external_body]
    pub fn mark_values(&self, marks: &mut [u8])
        requires
            self@.len() <= 8 * old(marks).len(),
        ensures
            final(marks).len() == old(marks).len(),
            forall|bit: int|
                0 <= bit < 8 * final(marks).len() ==> #[trigger] is_bit_set(final(marks)@, bit) == (
                bit < self@.len() && !self@[bit] || is_bit_set(old(marks)@, bit)),
    {
        trusted_body!(match &self.nulls {
            Some(nulls) => {
                let values = nulls.inner().bit_chunks();
                for (bytes, bits) in marks.chunks_mut(8).zip(values.iter_padded()) {
                    for (byte, bits) in bytes.iter_mut().zip(bits.to_le_bytes()) {
                        *byte |= bits;
                    }
                }
            }
            None => {
                let (whole_bytes, rows_left) = (self.row_count / 8, self.row_count % 8);
                marks[..whole_bytes].fill(u8::MAX);
                if rows_left > 0 {
                    marks[whole_bytes] |= (1 << rows_left) - 1;
                }
            }
        })
    }
}

/// The values of a field of the structs in a column. A field of a NULL struct is NULL.
pub assume_specification[ read_struct_field ](structs: &ArrayRef, field: usize) -> (values:
    ArrayRef)
    requires
        structs.column_type() matches Type::Struct(fields) && field < fields.len(),
    ensures
        structs.column_type() matches Type::Struct(fields) ==> values.column_type()
            == fields[field as int].field_type,
        values.values().len() == structs.values().len(),
        forall|row: int|
            0 <= row < structs.values().len() ==> #[trigger] values.values()[row]
                == match structs.values()[row] {
                Value::Struct(fields) => fields[field as int],
                _ => Value::Null,
            },
;

/// Which elements each list of a column has, where `None` is a list that is NULL.
#[verifier::external_body]
pub struct ElementRanges {
    #[cfg(not(verus_only))]
    offsets: OffsetBuffer<i32>,
    #[cfg(not(verus_only))]
    nulls: Option<NullBuffer>,
}

impl View for ElementRanges {
    type V = Seq<Option<Range<u32>>>;

    uninterp spec fn view(&self) -> Seq<Option<Range<u32>>>;
}

impl ElementRanges {
    #[verifier::external_body]
    pub fn read(&self, row: u32) -> (range: Option<Range<u32>>)
        requires
            row < self@.len(),
        ensures
            range == self@[row as int],
    {
        trusted_body!({
            let row = row as usize;
            let is_null = self.nulls.as_ref().is_some_and(|nulls| nulls.is_null(row));
            // Arrow counts the elements with integers that have a sign, but none is negative.
            (!is_null).then(|| self.offsets[row] as u32..self.offsets[row + 1] as u32)
        })
    }
}

/// Whether a column has `count` rows, whose lists are at `ranges` of `element_count` elements.
pub open spec fn are_ranges_of(
    ranges: Seq<Option<Range<u32>>>,
    count: nat,
    element_count: nat,
) -> bool {
    &&& ranges.len() == count
    &&& forall|row: int|
        0 <= row < count ==> (#[trigger] ranges[row] matches Some(range) ==> range.start
            <= range.end <= element_count)
}

/// The lists of a column. Those of all rows have their elements in one column.
pub struct Lists {
    pub ranges: ElementRanges,
    pub elements: ArrayRef,
}

#[verifier::external_body]
pub fn read_lists(column: &ArrayRef) -> (lists: Lists)
    requires
        column.column_type() is List,
    ensures
        column.column_type() matches Type::List(element_type) ==> lists.elements.column_type()
            == *element_type,
        ({
            let elements = lists.elements.values();
            &&& are_ranges_of(lists.ranges@, column.values().len(), elements.len())
            &&& forall|row: int|
                0 <= row < column.values().len() ==> #[trigger] column.values()[row]
                    == match lists.ranges@[row] {
                    Some(range) => Value::List(
                        elements.subrange(range.start as int, range.end as int),
                    ),
                    None => Value::Null,
                }
        }),
{
    trusted_body!({
        let lists = column.as_list::<i32>();
        Lists {
            ranges: ElementRanges {
                offsets: lists.offsets().clone(),
                nulls: lists.nulls().cloned(),
            },
            elements: lists.values().clone(),
        }
    })
}

/// The maps of a column. Those of all rows have their keys in one column, and their values in
/// another one, next to their keys.
pub struct Maps {
    pub ranges: ElementRanges,
    pub keys: ArrayRef,
    pub values: ArrayRef,
}

#[verifier::external_body]
pub fn read_maps(column: &ArrayRef) -> (maps: Maps)
    requires
        column.column_type() is Map,
    ensures
        column.column_type() matches Type::Map { key, value } ==> {
            &&& maps.keys.column_type() == *key
            &&& maps.values.column_type() == *value
        },
        ({
            let (keys, values) = (maps.keys.values(), maps.values.values());
            &&& keys.len() == values.len()
            &&& are_ranges_of(maps.ranges@, column.values().len(), keys.len())
            &&& forall|row: int|
                0 <= row < column.values().len() ==> #[trigger] column.values()[row]
                    == match maps.ranges@[row] {
                    Some(range) => Value::Map(
                        Seq::new(
                            (range.end - range.start) as nat,
                            |i: int| (keys[range.start + i], values[range.start + i]),
                        ),
                    ),
                    None => Value::Null,
                }
        }),
{
    trusted_body!({
        let maps = column.as_map();
        Maps {
            ranges: ElementRanges {
                offsets: maps.offsets().clone(),
                nulls: maps.nulls().cloned(),
            },
            keys: maps.keys().clone(),
            values: maps.values().clone(),
        }
    })
}

} // verus!
