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
use super::super::rle::IndexRun;
use super::super::{ColumnValues, plain};
use super::{DICTIONARY_PAGE_SIZE_LIMIT, MAX_DISTINCT_SHARE};

/// The longest value a view holds in itself instead of pointing at a buffer.
const MAX_INLINE_VIEW_LEN: u32 = 12;

/// A leaf's distinct values and where each of its values is among them.
pub(super) struct DistinctValues {
    /// The distinct values, in the order the leaf first holds them.
    pub(super) values: ArrayRef,
    /// The position in `values` of each of the leaf's values, in order,
    /// as runs of values at the same position.
    pub(super) index_runs: Vec<IndexRun>,
}

/// Reads each value of a leaf as the bytes that tell it apart from the
/// others.
enum ValueBytes<'leaf> {
    /// The fragment's fixed-width values back to back, `width` bytes each.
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
                let end = first_value + values.len() * width;
                Some(Self::Fixed {
                    bytes: &data.buffers()[0].as_slice()[first_value..end],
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

    /// The bits that stand for the value at `row` of fragment `fragment`,
    /// or `None` for a value that only its bytes identify.
    fn key_at(&self, fragment: usize, row: usize) -> Option<ValueKey> {
        match self {
            Self::Fixed { bytes, width } => {
                let value = &bytes[row * width..(row + 1) * width];
                let bits = match *width {
                    1 => u128::from(value[0]),
                    2 => u128::from(u16::from_le_bytes(value.try_into().unwrap())),
                    4 => u128::from(u32::from_le_bytes(value.try_into().unwrap())),
                    8 => u128::from(u64::from_le_bytes(value.try_into().unwrap())),
                    16 => u128::from_le_bytes(value.try_into().unwrap()),
                    _ => return None,
                };
                Some(ValueKey {
                    bits,
                    buffers_of_fragment: None,
                })
            }
            Self::StringView(values) => Some(ValueKey::of_view(values.views()[row], fragment)),
            Self::BinaryView(values) => Some(ValueKey::of_view(values.views()[row], fragment)),
            Self::String(_) => None,
        }
    }

    /// The first row after `row` that is not known to hold the same value
    /// as `row`, or the fragment's length. Two equal views hold the same
    /// value, so views are compared without reading their bytes.
    fn find_run_end(&self, row: usize) -> usize {
        let next_row = row + 1;
        let run_length = match self {
            Self::Fixed { bytes, width } => {
                let value = &bytes[row * width..next_row * width];
                bytes[next_row * width..]
                    .chunks_exact(*width)
                    .take_while(|other| *other == value)
                    .count()
            }
            Self::StringView(values) => count_leading_repeats(&values.views()[row..]),
            Self::BinaryView(values) => count_leading_repeats(&values.views()[row..]),
            Self::String(values) => {
                let value = values.value(row);
                (next_row..values.len())
                    .take_while(|&other| values.value(other) == value)
                    .count()
            }
        };
        next_row + run_length
    }
}

/// How many views after the first are the same as the first.
fn count_leading_repeats(views: &[u128]) -> usize {
    views[1..]
        .iter()
        .take_while(|&&view| view == views[0])
        .count()
}

/// Bits that are the same only for values with the same bytes, so a value
/// seen before is recognised without reading its bytes.
#[derive(Clone, Copy, PartialEq)]
struct ValueKey {
    /// The value itself when it fits, otherwise the view that points at it.
    bits: u128,
    /// The fragment whose buffers a view points into. `None` when `bits`
    /// holds the whole value, which then matches in every fragment.
    buffers_of_fragment: Option<u32>,
}

impl ValueKey {
    fn of_view(view: u128, fragment: usize) -> Self {
        let length = view as u32;
        Self {
            bits: view,
            buffers_of_fragment: (length > MAX_INLINE_VIEW_LEN).then_some(fragment as u32),
        }
    }
}

/// Where the values looked up most recently are among the distinct values.
/// Each key has one slot and replaces the key that held it before, so this
/// stays small however many distinct values a leaf has.
struct RecentPositions {
    slots: Vec<Option<(ValueKey, u32)>>,
}

impl RecentPositions {
    const SLOT_BITS: u32 = 10;

    fn new() -> Self {
        Self {
            slots: vec![None; 1 << Self::SLOT_BITS],
        }
    }

    fn slot_of(key: &ValueKey) -> usize {
        let folded = key.bits as u64
            ^ (key.bits >> u64::BITS) as u64
            ^ u64::from(key.buffers_of_fragment.unwrap_or(u32::MAX));
        (folded.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (u64::BITS - Self::SLOT_BITS)) as usize
    }

    fn find(&self, key: &ValueKey) -> Option<u32> {
        match &self.slots[Self::slot_of(key)] {
            Some((recent_key, position)) if recent_key == key => Some(*position),
            _ => None,
        }
    }

    fn insert(&mut self, key: ValueKey, position: u32) {
        self.slots[Self::slot_of(&key)] = Some((key, position));
    }
}

/// The run of equal values that a fragment's next value belongs to.
#[derive(Clone, Copy, Default)]
struct Run {
    /// The fragment row the run ends before.
    end: u32,
    /// Where the run's value is among the distinct values.
    position: u32,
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
    let mut index_runs: Vec<IndexRun> = Vec::new();
    // The value of the row before, and its position among the distinct
    // values. A value often repeats from one row to the next, above all in
    // a leaf the rows are sorted by, and a repeated value is at the same
    // position without a lookup.
    let mut previous: Option<(&[u8], u32)> = None;
    // A fragment's values are taken in order, and equal values mostly sit
    // next to each other in it, so a value is looked up once for its whole
    // run in the fragment. The leaf takes many values in a row from one
    // fragment before it turns to another, so it is walked a stretch of
    // those at a time, and each stretch a run of equal values at a time.
    let mut run_by_fragment = vec![Run::default(); fragments.len()];
    let mut recent_positions = RecentPositions::new();
    for (fragment, offsets) in values.stretches_from(0) {
        let mut offset = offsets.start;
        while offset < offsets.end {
            let run = &mut run_by_fragment[fragment];
            if offset < run.end as usize {
                let end = offsets.end.min(run.end as usize);
                let count = (end - offset) as u32;
                match index_runs.last_mut() {
                    Some(last) if last.index == run.position => last.count += count,
                    _ => index_runs.push(IndexRun {
                        index: run.position,
                        count,
                    }),
                }
                offset = end;
                continue;
            }
            let key = readers[fragment].key_at(fragment, offset);
            let position = match key.and_then(|key| recent_positions.find(&key)) {
                Some(position) => position,
                None => {
                    let value = readers[fragment].value_at(offset);
                    let position = match previous {
                        Some((previous_value, previous_position)) if previous_value == value => {
                            previous_position
                        }
                        _ => {
                            let next_position = first_rows.len() as u32;
                            let position = *position_of_value.entry(value).or_insert(next_position);
                            if position == next_position {
                                first_rows.push((fragment, offset));
                                plain_bytes +=
                                    fixed_plain_width.unwrap_or(size_of::<u32>() + value.len());
                                if first_rows.len() >= distinct_limit
                                    || plain_bytes >= DICTIONARY_PAGE_SIZE_LIMIT
                                {
                                    return Ok(None);
                                }
                            }
                            previous = Some((value, position));
                            position
                        }
                    };
                    if let Some(key) = key {
                        recent_positions.insert(key, position);
                    }
                    position
                }
            };
            *run = Run {
                end: readers[fragment].find_run_end(offset) as u32,
                position,
            };
        }
    }
    // Only the distinct values need a contiguous array. All other rows
    // are already represented by their dictionary indices.
    let arrays: Vec<_> = fragments.iter().map(|array| array.as_ref()).collect();
    let distinct = arrow_select::interleave::interleave(&arrays, &first_rows)?;
    Ok(Some(DistinctValues {
        values: distinct,
        index_runs,
    }))
}
