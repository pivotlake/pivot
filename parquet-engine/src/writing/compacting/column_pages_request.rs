//! A request for the pages of one column that hold given rows.

use std::ops::Range;

use dispatch::io::FileRange;

use crate::ParquetTable;
use crate::types::leaves::leaf_range;

/// A request for rows of one column of one input row group, with the pages
/// of the file that hold them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnPagesRequest {
    /// The input row group's index in the table's row groups.
    pub row_group: usize,
    /// The column's index in the table's schema.
    pub column: usize,
    /// The rows wanted, as positions in the row group.
    pub rows: Range<u32>,
    /// The pages to read for each leaf of the column, in leaf order. `None`
    /// for a leaf the file has no chunk for.
    pub leaves: Vec<Option<LeafPages>>,
}

impl ColumnPagesRequest {
    /// The request for `rows` of `column` of the input row group
    /// `row_group` of `table`: for each leaf of the column, the pages that
    /// hold those rows, and the dictionary page.
    ///
    /// `rows` is not empty, and the file has an offset index for every
    /// chunk of the column.
    pub(super) fn new(
        table: &ParquetTable,
        row_group: usize,
        column: usize,
        rows: Range<u32>,
    ) -> Self {
        let metadata = &table.row_groups()[row_group];
        let leaves = leaf_range(metadata.schema.fields(), column)
            .map(|leaf| {
                let chunk = &metadata.columns[leaf];
                if chunk.absent {
                    return None;
                }
                // Pages are in row order and the first starts at row 0.
                let pages = metadata.list_pages(leaf);
                let first_page = pages.partition_point(|page| page.first_row <= rows.start) - 1;
                let pages_end = pages.partition_point(|page| page.first_row < rows.end);
                let first_page = &pages[first_page];
                let last_page = &pages[pages_end - 1];
                let data_pages_end = last_page.offset + last_page.compressed_size as u64;
                Some(LeafPages {
                    dictionary_page: chunk.dictionary_page_offset.map(|dictionary_page| {
                        FileRange::new(
                            dictionary_page as usize,
                            (chunk.data_page_offset - dictionary_page) as usize,
                        )
                    }),
                    data_pages: FileRange::new(
                        first_page.offset as usize,
                        (data_pages_end - first_page.offset) as usize,
                    ),
                    first_row: first_page.first_row,
                })
            })
            .collect();
        Self {
            row_group,
            column,
            rows,
            leaves,
        }
    }
}

/// The pages of one leaf's column chunk that hold the rows of a
/// [`ColumnPagesRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafPages {
    /// The chunk's dictionary page, if it has one.
    pub dictionary_page: Option<FileRange>,
    /// The data pages that hold the rows. They are whole pages, next to
    /// each other in the file. The first and the last may also hold rows
    /// that are not wanted.
    pub data_pages: FileRange,
    /// The position, in the row group, of the first row of the first of
    /// those pages.
    pub first_row: u32,
}
