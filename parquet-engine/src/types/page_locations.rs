//! Locate the pages covering a range of rows in a column chunk.
//! The footer points to each chunk's offset index. Each index entry gives
//! the file offset, compressed size and first row of one data page.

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
    /// Contiguous data pages covering the requested rows. The first and last
    /// pages can include extra rows.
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
    /// The page locations of a file none of whose offset indexes is read: no
    /// chunk of `footer` lists a page, so each is read whole.
    pub(crate) fn without_offset_indexes(footer: &FileMetaData) -> Self {
        let chunk_count = footer
            .row_groups
            .iter()
            .map(|group| group.columns.len())
            .sum();
        Self {
            pages: Vec::new(),
            chunk_ends: vec![0; chunk_count],
        }
    }

    /// Merge adjacent indexes, even if the file stores them in a different
    /// order from its chunks. Never request row data between distant indexes.
    pub(crate) fn offset_index_ranges(footer: &FileMetaData) -> Vec<FileRange> {
        let mut ranges: Vec<_> = footer
            .row_groups
            .iter()
            .flat_map(|group| &group.columns)
            .filter_map(|chunk| chunk.find_offset_index())
            .collect();
        ranges.sort_unstable_by_key(|range| range.offset);
        ranges.dedup_by(|next, previous| {
            if next.offset > previous.offset + previous.len {
                return false;
            }
            previous.len = previous.len.max(next.offset + next.len - previous.offset);
            true
        });
        ranges
    }

    /// Read each index from the region covering its file offset. Regions
    /// are sorted by offset. A file usually has just one contiguous region.
    pub(crate) fn parse(footer: &FileMetaData, regions: &[(usize, Vec<u8>)]) -> Result<Self> {
        let mut page_locations = Self::default();
        for chunk in footer.row_groups.iter().flat_map(|group| &group.columns) {
            let Some(place) = chunk.find_offset_index() else {
                page_locations.push_chunk(&OffsetIndex {
                    page_locations: Vec::new(),
                })?;
                continue;
            };
            let end = regions.partition_point(|(offset, _)| *offset <= place.offset);
            let index_bytes = regions[..end]
                .last()
                .and_then(|(offset, bytes)| bytes.get(place.offset - offset..))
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
