//! How many bytes the decoded values of a column own, from its type alone.
//!
//! The cutter asks the memory budget for this much before it sends rows to
//! be decoded, and the compacter gives it back when the rows arrive
//! decoded: by then the budget counts the blocks the values lie in.

use std::ops::Range;

use arrow_schema::{DataType, Field};

use crate::writing::error::{WriteError, WriteResult};

/// What the decoded values of a column own, as its type says.
///
/// A string or binary value is decoded as a 16-byte view into its page or
/// its dictionary, so its text is not the values' own: the pages are
/// counted apart.
#[derive(Default, Clone, Copy)]
pub(crate) struct DecodedSize {
    /// The bytes the values of one row own, bitmaps apart: the view of each
    /// string or binary leaf, and the width of each fixed-width leaf.
    bytes_per_row: usize,
    /// How many bitmaps of one bit per row the values own at most: the
    /// values of each boolean leaf and the validity of each nullable
    /// field. The decoder leaves the validity out of values that hold no
    /// null, which is only known once they are decoded.
    bitmap_count: usize,
}

impl DecodedSize {
    /// What the decoded values of `field` own. A struct owns what its
    /// children do.
    pub(crate) fn compute_for_field(field: &Field) -> WriteResult<Self> {
        let mut size = match field.data_type() {
            DataType::Struct(children) => {
                let mut size = Self::default();
                for child in children {
                    let child_size = Self::compute_for_field(child)?;
                    size.bytes_per_row += child_size.bytes_per_row;
                    size.bitmap_count += child_size.bitmap_count;
                }
                size
            }
            DataType::Boolean => Self {
                bytes_per_row: 0,
                bitmap_count: 1,
            },
            DataType::Utf8View
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::BinaryView
            | DataType::Binary
            | DataType::LargeBinary => Self {
                bytes_per_row: size_of::<u128>(),
                bitmap_count: 0,
            },
            data_type => Self {
                bytes_per_row: data_type
                    .primitive_width()
                    .ok_or_else(|| WriteError::CompactionOfUndecodedType(data_type.clone()))?,
                bitmap_count: 0,
            },
        };
        size.bitmap_count += field.is_nullable() as usize;
        Ok(size)
    }

    /// The most bytes the decoded values of the first `row_count` rows of a
    /// row group own.
    fn count_bytes_of_first_rows(&self, row_count: u32) -> usize {
        let row_count = row_count as usize;
        row_count * self.bytes_per_row + self.bitmap_count * row_count.div_ceil(8)
    }

    /// The most bytes the decoded values of the rows `rows` of a row group
    /// own: what its first `rows.end` rows own beyond its first
    /// `rows.start`. Counted so, the rows of a row group add up to the same
    /// bytes in whatever stretches they are counted: the cutter counts
    /// them as it cuts them, and the compacter as they arrive.
    pub(crate) fn count_bytes_of_rows(&self, rows: &Range<u32>) -> usize {
        self.count_bytes_of_first_rows(rows.end) - self.count_bytes_of_first_rows(rows.start)
    }
}
