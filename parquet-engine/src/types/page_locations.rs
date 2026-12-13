//! Where the data pages of a file's column chunks are.
//!
//! A Parquet file may carry an offset index for each column chunk: the
//! list of the chunk's data pages, with where each is in the file and
//! which row it starts at. With it a reader can fetch only the pages that
//! hold the rows it wants. The offset indexes are stored outside the
//! footer, and the footer says where each one is.

use std::ops::Range;
use std::sync::Arc;

use dispatch::io::FileRange;

use crate::thrift::footer::{FileMetaData, OffsetIndex};
use crate::thrift::parquet_thrift::{ReadThrift, ThriftSliceInputProtocol};
use crate::types::table::{Error, Result};

/// One data page of a column chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageLocation {
    /// The offset in the file of the page's header.
    pub offset: u64,
    /// The page's size in the file: its header and its compressed body.
    pub compressed_size: u32,
    /// The page's first row, counted from the first row of its row group.
    pub first_row: u32,
}

impl PageLocation {
    /// The offset index lists pages in row order, starting at row zero.
    pub(crate) fn containing_row(pages: &[Self], row: u32) -> Option<&Self> {
        let end = pages.partition_point(|page| page.first_row <= row);
        pages[..end].last()
    }
}

/// Whole pages covering a contiguous range of input rows in one leaf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafPages {
    /// The chunk's dictionary page, if it has one.
    pub dictionary_page: Option<FileRange>,
    /// The data pages that hold the rows. They are whole pages, next to
    /// each other in the file. The first and the last may also hold rows
    /// that are not wanted.
    pub data_pages: FileRange,
}

impl LeafPages {
    /// A partial read can skip data pages between the dictionary and the
    /// first requested page. The indexer still receives them in file order.
    pub(crate) fn file_ranges(&self) -> impl Iterator<Item = FileRange> {
        let data = self.data_pages;
        let ranges = match self.dictionary_page {
            Some(page) if page.offset + page.len == data.offset => {
                // A read starting at the first data page needs only one IO.
                [None, Some(FileRange::new(page.offset, page.len + data.len))]
            }
            dictionary => [dictionary, Some(data)],
        };
        ranges.into_iter().flatten()
    }

    pub(crate) fn for_rows(
        group: &crate::RowGroupMetadata,
        leaf: usize,
        rows: &Range<u32>,
    ) -> Option<Self> {
        let chunk = &group.columns[leaf];
        if chunk.absent || chunk.pages.is_empty() || rows.is_empty() {
            return None;
        }

        // The first page starts at zero. Find the pages containing the
        // first and last requested rows, including any extra rows at either edge.
        let pages = group.list_pages(leaf);
        let first_data_page = PageLocation::containing_row(pages, rows.start)?;
        let last_data_page = PageLocation::containing_row(pages, rows.end - 1)?;
        let data_pages_end_offset = last_data_page.offset + last_data_page.compressed_size as u64;
        Some(Self {
            dictionary_page: chunk.dictionary_page_offset.map(|offset| {
                FileRange::new(offset as usize, (chunk.data_page_offset - offset) as usize)
            }),
            data_pages: FileRange::new(
                first_data_page.offset as usize,
                (data_pages_end_offset - first_data_page.offset) as usize,
            ),
        })
    }
}

/// The data pages of every column chunk of one file, as its offset indexes
/// list them.
#[derive(Debug, Default)]
pub struct FilePageLocations {
    /// Every chunk's pages, one chunk after another in the order the footer
    /// lists the chunks.
    pages: Vec<PageLocation>,
    /// For each chunk, where its pages end in `pages`. They start where the
    /// pages of the chunk before end.
    chunk_ends: Vec<u32>,
}

impl FilePageLocations {
    /// The part of the file that holds its offset indexes: from the start
    /// of the first to the end of the last. `None` if no chunk has one.
    pub(crate) fn find_offset_indexes(footer: &FileMetaData) -> Option<FileRange> {
        let chunks = footer.row_groups.iter().flat_map(|group| &group.columns);
        let mut offset_indexes = chunks.filter_map(|chunk| chunk.find_offset_index());
        let first = offset_indexes.next()?;
        let (mut start, mut end) = (first.offset, first.offset + first.len);
        for offset_index in offset_indexes {
            start = start.min(offset_index.offset);
            end = end.max(offset_index.offset + offset_index.len);
        }
        Some(FileRange::new(start, end - start))
    }

    /// Parses the offset index of every chunk `footer` lists. `bytes` are
    /// the file's bytes from `bytes_offset` on, and hold every offset index
    /// (see [`find_offset_indexes`](Self::find_offset_indexes)). A chunk
    /// with no offset index gets no pages.
    pub(crate) fn parse(footer: &FileMetaData, bytes: &[u8], bytes_offset: usize) -> Result<Self> {
        let mut page_locations = Self::default();
        for chunk in footer.row_groups.iter().flat_map(|group| &group.columns) {
            let Some(place) = chunk.find_offset_index() else {
                page_locations.push_chunk(&OffsetIndex {
                    page_locations: Vec::new(),
                })?;
                continue;
            };
            let index_bytes = place
                .offset
                .checked_sub(bytes_offset)
                .and_then(|start| bytes.get(start..))
                .and_then(|remaining| remaining.get(..place.len))
                .ok_or_else(|| Error::InvalidFooter("offset index outside footer read".into()))?;
            let mut protocol = ThriftSliceInputProtocol::new(index_bytes);
            let offset_index = OffsetIndex::read_thrift(&mut protocol)
                .map_err(|error| Error::InvalidFooter(format!("offset index: {error}")))?;
            let metadata = chunk
                .meta_data
                .as_ref()
                .ok_or_else(|| Error::InvalidFooter("missing column metadata".into()))?;
            let start = metadata
                .dictionary_page_offset
                .unwrap_or(metadata.data_page_offset);
            let end = start
                .checked_add(metadata.total_compressed_size)
                .ok_or_else(|| Error::InvalidFooter("column chunk size overflow".into()))?;
            if start < 0 || start > metadata.data_page_offset || end < metadata.data_page_offset {
                return Err(Error::InvalidFooter(
                    "invalid dictionary or data page offset".into(),
                ));
            }
            let mut previous_end = metadata.data_page_offset;
            let mut previous_row = None;
            for page in &offset_index.page_locations {
                if page.offset < previous_end
                    || page.compressed_page_size <= 0
                    || page.offset > end - i64::from(page.compressed_page_size)
                    || previous_row
                        .map_or(page.first_row_index != 0, |row| page.first_row_index <= row)
                {
                    return Err(Error::InvalidFooter(format!(
                        "invalid offset index page: {page:?}"
                    )));
                }
                previous_end = page.offset + i64::from(page.compressed_page_size);
                previous_row = Some(page.first_row_index);
            }
            page_locations.push_chunk(&offset_index)?;
        }
        Ok(page_locations)
    }

    /// Adds the pages of the next chunk in the footer's order.
    pub(crate) fn push_chunk(&mut self, offset_index: &OffsetIndex) -> Result<()> {
        for page in &offset_index.page_locations {
            let location = (
                u64::try_from(page.offset),
                u32::try_from(page.compressed_page_size),
                u32::try_from(page.first_row_index),
            );
            let (Ok(offset), Ok(compressed_size), Ok(first_row)) = location else {
                return Err(Error::InvalidFooter(format!(
                    "offset index: a page location is out of range: {page:?}"
                )));
            };
            self.pages.push(PageLocation {
                offset,
                compressed_size,
                first_row,
            });
        }
        self.chunk_ends.push(self.pages.len() as u32);
        Ok(())
    }

    /// Which of the file's pages are those of `chunk`, counted in the
    /// order the footer lists the chunks.
    pub(crate) fn find_pages_of_chunk(&self, chunk: usize) -> Range<u32> {
        let start = match chunk {
            0 => 0,
            _ => self.chunk_ends[chunk - 1],
        };
        start..self.chunk_ends[chunk]
    }

    /// Every chunk's pages, to be shared by the file's row groups.
    pub(crate) fn into_pages(self) -> Arc<[PageLocation]> {
        self.pages.into()
    }
}
