//! The pages of a range as their file stores them, for an operator that decodes
//! a range itself instead of giving it to the [`Decoder`](crate::Decoder).

use crate::reading::range_cutter::row_group_pages::{
    DecodeRange, PageContent, RangeColumn, StoredPage,
};
use crate::thrift::general::{Encoding, Type};
use crate::types::metadata::ColumnChunkMeta;
use bytes::Bytes;
use std::sync::Arc;

/// How a file stores each value of a column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PhysicalType {
    Boolean,
    Int32,
    Int64,
    Float,
    Double,
    /// Any number of bytes.
    ByteArray,
    /// This many bytes.
    FixedLenByteArray(usize),
}

impl PhysicalType {
    /// `None` for a type no column can be decoded from.
    fn of_chunk(chunk: &ColumnChunkMeta) -> Option<Self> {
        let stored = Type::VARIANTS
            .iter()
            .find(|stored| **stored as i32 == chunk.physical_type)?;
        match stored {
            Type::BOOLEAN => Some(Self::Boolean),
            Type::INT32 => Some(Self::Int32),
            Type::INT64 => Some(Self::Int64),
            Type::FLOAT => Some(Self::Float),
            Type::DOUBLE => Some(Self::Double),
            Type::BYTE_ARRAY => Some(Self::ByteArray),
            Type::FIXED_LEN_BYTE_ARRAY => {
                let width = usize::try_from(chunk.fixed_len_byte_width?).ok()?;
                Some(Self::FixedLenByteArray(width))
            }
            Type::INT96 => None,
        }
    }
}

/// A dictionary page, whose entries are in the PLAIN encoding.
pub struct DictionaryPage {
    pub entry_count: usize,
    pub buffers: Vec<Bytes>,
}

/// The decompressed bytes of a data page, which can be split over several
/// buffers at any place.
///
/// Where a value can be missing, the bytes start with the definition levels.
/// The values that are not missing follow.
#[derive(Clone, Copy)]
pub enum PageBytes<'a> {
    /// The values are in the PLAIN encoding.
    Plain(&'a [Bytes]),
    /// The values are positions in the dictionary of the column.
    Dictionary(&'a [Bytes]),
    /// The values are integers in the DELTA_BINARY_PACKED encoding.
    DeltaBinaryPacked(&'a [Bytes]),
    /// The values are in the DELTA_LENGTH_BYTE_ARRAY encoding.
    DeltaLengthByteArray(&'a [Bytes]),
    /// The values are booleans in the RLE encoding.
    Rle(&'a [Bytes]),
    /// The values are in an encoding that the decoder does not read either.
    OtherEncoding,
    /// None of the rows was asked for, so the page was not decompressed.
    Skipped,
}

impl StoredPage {
    /// Which row of the row group the first one of the page is.
    pub fn first_row(&self) -> u32 {
        self.first_row
    }

    pub fn row_count(&self) -> u32 {
        self.rows
    }

    pub fn bytes(&self) -> PageBytes<'_> {
        match &self.content {
            PageContent::Skipped(_) => PageBytes::Skipped,
            PageContent::Data(page) => match page.header.encoding {
                Encoding::PLAIN => PageBytes::Plain(&page.data),
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                    PageBytes::Dictionary(&page.data)
                }
                Encoding::DELTA_BINARY_PACKED => PageBytes::DeltaBinaryPacked(&page.data),
                Encoding::DELTA_LENGTH_BYTE_ARRAY => PageBytes::DeltaLengthByteArray(&page.data),
                Encoding::RLE => PageBytes::Rle(&page.data),
                _ => PageBytes::OtherEncoding,
            },
        }
    }
}

/// A column of a range whose values are stored one by one, as they are.
#[derive(Clone, Copy)]
pub struct StoredColumn<'a> {
    physical_type: PhysicalType,
    max_definition_level: u16,
    column: &'a RangeColumn,
}

impl<'a> StoredColumn<'a> {
    pub fn physical_type(&self) -> PhysicalType {
        self.physical_type
    }

    /// The definition level of a value that is there. Where it is zero, none
    /// can be missing, and the pages have no definition levels.
    pub fn max_definition_level(&self) -> u16 {
        self.max_definition_level
    }

    /// The pages the rows of the range are in, in the order of their rows.
    /// The first and the last one can have other rows as well.
    pub fn pages(&self) -> &'a [Arc<StoredPage>] {
        &self.column.pages
    }

    /// The dictionary page, if the column has one and the
    /// [`RangeCutterFactory`](crate::RangeCutterFactory) was told to keep it.
    pub fn dictionary_page(&self) -> Option<&'a DictionaryPage> {
        self.column.dictionary_page.as_deref()
    }
}

impl DecodeRange {
    /// The pages of output column `column`. `None` for one that is put
    /// together from its pages in another way, like a variant (see
    /// [`stored_variant`](Self::stored_variant)) or a struct, and for one the
    /// file does not have (see [`is_column_absent`](Self::is_column_absent)).
    pub fn stored_column(&self, column: usize) -> Option<StoredColumn<'_>> {
        self.stored_leaf(self.plan().unchanged_scalar_leaf(column)?)
    }

    /// Whether the file does not have output column `column`, or the variants
    /// that it is read out of. All its values are NULL then.
    pub fn is_column_absent(&self, column: usize) -> bool {
        let chunks = self.metadata().columns();
        let mut leaves = self.plan().list_file_leaves(column).peekable();
        leaves.peek().is_some() && leaves.all(|leaf| chunks[leaf].absent)
    }

    /// The pages of the decoded leaf `leaf`, unless the file does not have it.
    pub(super) fn stored_leaf(&self, leaf: usize) -> Option<StoredColumn<'_>> {
        let chunk = &self.metadata().columns()[self.plan().file_leaves[leaf]];
        if chunk.absent {
            return None;
        }
        Some(StoredColumn {
            physical_type: PhysicalType::of_chunk(chunk)?,
            max_definition_level: u16::try_from(chunk.max_def_level).ok()?,
            column: self.column(leaf),
        })
    }
}
