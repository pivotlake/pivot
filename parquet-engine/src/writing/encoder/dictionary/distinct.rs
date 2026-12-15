//! Collects a leaf's distinct values for a dictionary, stopping at the first
//! value that takes them past what a dictionary may hold.
//!
//! A leaf whose values are nearly all different, or few but very large, gets
//! no dictionary. Finding that out should cost in proportion to the limit and
//! not to the leaf, so the values are visited one at a time and the collection
//! is abandoned the moment a limit is reached, instead of building the whole
//! dictionary and measuring it afterwards.

use ahash::HashMap;
use arrow_array::cast::AsArray;
use arrow_array::types::{BinaryViewType, StringViewType};
use arrow_array::{Array, ArrayRef, BinaryViewArray, StringArray, StringViewArray};
use arrow_data::ArrayData;
use arrow_schema::DataType;

use super::super::super::error::WriteResult;
use super::super::{ColumnValues, plain};
use super::{DICTIONARY_PAGE_SIZE_LIMIT, MAX_DISTINCT_SHARE};

/// A leaf's distinct values and where each of its values is among them.
pub(super) struct DistinctValues {
    /// The distinct values, in the order the leaf first holds them.
    pub(super) values: ArrayRef,
    /// Each of the leaf's values as its position in `values`.
    pub(super) indices: Vec<u32>,
}

/// Reads each value of a leaf as the bytes that tell it apart from the
/// others.
enum ValueBytes<'leaf> {
    /// Fixed-width values back to back, `width` bytes each.
    Fixed {
        bytes: &'leaf [u8],
        width: usize,
    },
    StringView(&'leaf StringViewArray),
    BinaryView(&'leaf BinaryViewArray),
    String(&'leaf StringArray),
}

impl<'leaf> ValueBytes<'leaf> {
    /// The reader for `values`, whose buffers `data` holds, or `None` for a
    /// type that has no dictionary form here.
    fn try_new(values: &'leaf ArrayRef, data: &'leaf ArrayData) -> Option<Self> {
        match values.data_type() {
            DataType::Utf8View => Some(Self::StringView(values.as_byte_view::<StringViewType>())),
            DataType::BinaryView => Some(Self::BinaryView(values.as_byte_view::<BinaryViewType>())),
            DataType::Utf8 => Some(Self::String(values.as_string::<i32>())),
            // A boolean is bits already, which the format stores without a
            // dictionary.
            DataType::Boolean => None,
            data_type => {
                let width = data_type.primitive_width()?;
                let first_value = data.offset() * width;
                Some(Self::Fixed {
                    bytes: &data.buffers()[0].as_slice()[first_value..],
                    width,
                })
            }
        }
    }

    fn value_at(&self, row: usize) -> &'leaf [u8] {
        match self {
            Self::Fixed { bytes, width } => &bytes[row * width..(row + 1) * width],
            Self::StringView(values) => values.value(row).as_bytes(),
            Self::BinaryView(values) => values.value(row),
            Self::String(values) => values.value(row).as_bytes(),
        }
    }
}

/// How many bytes one value of `values` takes PLAIN-encoded when every value
/// takes the same, or `None` for a type whose values are each as long as
/// their bytes plus a length prefix.
fn fixed_plain_width(values: &ArrayRef) -> WriteResult<Option<usize>> {
    if matches!(
        values.data_type(),
        DataType::Utf8View | DataType::BinaryView | DataType::Utf8
    ) {
        return Ok(None);
    }
    let mut one_value = Vec::new();
    plain::encode_into(values.slice(0, 1).as_ref(), &mut one_value)?;
    Ok(Some(one_value.len()))
}

/// Stop as soon as the dictionary would exceed either limit.
pub(super) fn collect_distinct_values(
    values: &impl ColumnValues,
) -> WriteResult<Option<DistinctValues>> {
    let distinct_limit = values.value_count().div_ceil(MAX_DISTINCT_SHARE);
    if distinct_limit <= 1 {
        return Ok(None);
    }
    let fragments = values.fragments();
    let data: Vec<_> = fragments.iter().map(|array| array.to_data()).collect();
    let Some(readers) = fragments
        .iter()
        .zip(&data)
        .map(|(array, data)| ValueBytes::try_new(array, data))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let Some((first_fragment, _)) = values.stretches_from(0).next() else {
        return Ok(None);
    };
    let fixed_plain_width = fixed_plain_width(&fragments[first_fragment])?;

    let mut position_of_value: HashMap<&[u8], u32> = HashMap::default();
    // The row each distinct value was first seen at.
    let mut first_rows = Vec::new();
    let mut plain_bytes = 0;
    let mut indices = Vec::with_capacity(values.value_count());
    // The value of the row before, and its position among the distinct
    // values. A value often repeats from one row to the next, above all in
    // a leaf the rows are sorted by, and a repeated value is at the same
    // position without a lookup.
    let mut previous: Option<(&[u8], u32)> = None;
    let positions = values
        .stretches_from(0)
        .flat_map(|(fragment, offsets)| offsets.map(move |offset| (fragment, offset)));
    for (fragment, offset) in positions {
        let value = readers[fragment].value_at(offset);
        if let Some((previous_value, previous_position)) = previous
            && previous_value == value
        {
            indices.push(previous_position);
            continue;
        }
        let next_position = first_rows.len() as u32;
        let position = *position_of_value.entry(value).or_insert(next_position);
        if position == next_position {
            first_rows.push((fragment, offset));
            plain_bytes += fixed_plain_width.unwrap_or(size_of::<u32>() + value.len());
            if first_rows.len() >= distinct_limit || plain_bytes >= DICTIONARY_PAGE_SIZE_LIMIT {
                return Ok(None);
            }
        }
        previous = Some((value, position));
        indices.push(position);
    }
    // Only the distinct values need a contiguous array. All other rows
    // are already represented by their dictionary indices.
    let arrays: Vec<_> = fragments.iter().map(|array| array.as_ref()).collect();
    let distinct = arrow_select::interleave::interleave(&arrays, &first_rows)?;
    Ok(Some(DistinctValues {
        values: distinct,
        indices,
    }))
}
