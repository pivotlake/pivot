//! Locate the pages holding a read's selected rows in a column chunk.
//! The footer points to each chunk's offset index. Each index entry gives
//! the file offset, compressed size and first row of one data page.

use std::ops::Range;
use std::sync::Arc;

use dispatch::io::FileRange;

use crate::thrift::footer::{FileMetaData, OffsetIndex};
use crate::thrift::parquet_thrift::{ReadThrift, ThriftSliceInputProtocol};
use crate::types::metadata::RowSelection;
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

/// The pages of one leaf that hold the rows a read selects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafPages {
    /// The chunk's dictionary page, if it has one.
    pub dictionary_page: Option<FileRange>,
    /// The data pages holding a selected row, in file order. A page can hold
    /// other rows too, and pages with no selected row are left out.
    pub data_pages: Vec<SelectedPage>,
}

/// A data page that holds a selected row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectedPage {
    pub location: PageLocation,
    /// Every row of the page, counted from the first row of its row group.
    pub rows: Range<u32>,
}

impl LeafPages {
    /// The bytes to read, in file order. Pages that follow each other in the
    /// file are read together.
    pub(crate) fn file_ranges(&self) -> impl Iterator<Item = FileRange> {
        let data_pages = self.data_pages.iter().map(|page| {
            FileRange::new(
                page.location.offset as usize,
                page.location.compressed_size as usize,
            )
        });
        let mut ranges: Vec<FileRange> = Vec::new();
        for page in self.dictionary_page.into_iter().chain(data_pages) {
            match ranges.last_mut() {
                Some(previous) if previous.offset + previous.len == page.offset => {
                    previous.len += page.len;
                }
                _ => ranges.push(page),
            }
        }
        ranges.into_iter()
    }

    /// The pages of `leaf` holding a row of `selection`. Returns `None` when
    /// the read takes the whole chunk: every row is selected, or the file does
    /// not say where the chunk's pages are.
    pub(crate) fn for_selection(
        group: &crate::RowGroupMetadata,
        leaf: usize,
        selection: &RowSelection,
    ) -> Option<Self> {
        let chunk = &group.columns[leaf];
        if matches!(selection, RowSelection::All) || chunk.absent || chunk.pages.is_empty() {
            return None;
        }
        let pages = group.list_pages(leaf);
        let page_ends = pages[1..]
            .iter()
            .map(|next| next.first_row)
            .chain([group.num_rows as u32]);
        let data_pages: Vec<SelectedPage> = pages
            .iter()
            .zip(page_ends)
            .map(|(&location, end)| SelectedPage {
                location,
                rows: location.first_row..end,
            })
            .filter(|page| selection.selects_any_of(&page.rows))
            .collect();
        if data_pages.is_empty() {
            return None;
        }
        Some(Self {
            dictionary_page: chunk.dictionary_page_offset.map(|offset| {
                FileRange::new(offset as usize, (chunk.data_page_offset - offset) as usize)
            }),
            data_pages,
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
