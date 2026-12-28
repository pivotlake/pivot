//! Readers over one column chunk's pages, a batch of rows at a time, its
//! dictionary page, and its byte-array values.

use bytes::Bytes;

use super::Error;
use super::bits::{Unpacked, prefetch_range, read_bits};
use super::delta::DeltaDecoder;
use super::hybrid::{HybridDecoder, PlacedRun, PlacedValues};
use super::index_set::{IndexFlags, RowMarks};
use super::scan::ColumnChunkPages;
use crate::thrift::general::Encoding;
use crate::types::page::DataPage;

/// The dictionary indices of a dictionary-encoded column chunk.
pub struct IndexReader<'a> {
    chunk: &'a ColumnChunkPages,
    pages: std::slice::Iter<'a, DataPage>,
    decoder: Option<HybridDecoder>,
    left_in_page: usize,
}

impl<'a> IndexReader<'a> {
    /// Fails for a chunk with a page that is not dictionary encoded, or whose
    /// indices are wider than `max_width` bits. Every index read is below
    /// `1 << max_width`.
    pub fn new(chunk: &'a ColumnChunkPages, max_width: u32) -> Result<Self, Error> {
        for page in &chunk.pages {
            if !matches!(
                page.header.encoding,
                Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
            ) {
                return Err(Error::Unsupported(format!(
                    "expected dictionary-encoded pages, found {}",
                    page.header.encoding
                )));
            }
            let width = chunk
                .slice_page_values(page)
                .first()
                .copied()
                .ok_or_else(|| Error::Unsupported("an empty dictionary-encoded page".into()))?;
            if u32::from(width) > max_width {
                return Err(Error::Unsupported(format!(
                    "indices {width} bits wide where at most {max_width} were expected"
                )));
            }
        }
        Ok(Self {
            chunk,
            pages: chunk.pages.iter(),
            decoder: None,
            left_in_page: 0,
        })
    }

    /// Decodes the next `out.len()` indices. The chunk must hold them.
    #[inline]
    pub fn read<T: Unpacked>(&mut self, out: &mut [T]) {
        let mut filled = 0;
        while filled < out.len() {
            if self.left_in_page == 0 {
                let page = self
                    .pages
                    .next()
                    .expect("the chunk holds the rows asked for");
                self.left_in_page = page.header.num_values as usize;
                self.decoder = Some(HybridDecoder::new(self.chunk.slice_page_values(page)));
                continue;
            }
            let count = (out.len() - filled).min(self.left_in_page);
            self.decoder
                .as_mut()
                .expect("a page is open")
                .read(&mut out[filled..filled + count]);
            self.left_in_page -= count;
            filled += count;
        }
        // The caller's next batch is most likely this size again.
        if let Some(decoder) = &self.decoder {
            decoder.prefetch_next(out.len().min(self.left_in_page));
        }
    }
}

impl IndexReader<'_> {
    /// Takes every mark of `marks` away, then marks those of the next
    /// `row_count` rows whose index is in `flags`, counted from the reader's
    /// next row. The chunk must hold the rows. Fails for an index past the
    /// flags' dictionary.
    pub fn mark_members(
        &mut self,
        flags: &IndexFlags,
        row_count: usize,
        marks: &mut RowMarks,
    ) -> Result<(), Error> {
        marks.reset(row_count);
        let mut tested = 0;
        while tested < row_count {
            if self.left_in_page == 0 {
                let page = self
                    .pages
                    .next()
                    .expect("the chunk holds the rows asked for");
                self.left_in_page = page.header.num_values as usize;
                self.decoder = Some(HybridDecoder::new(self.chunk.slice_page_values(page)));
                continue;
            }
            let count = (row_count - tested).min(self.left_in_page);
            let are_all_known = self
                .decoder
                .as_mut()
                .expect("a page is open")
                .mark_members(flags, count, tested, marks);
            if !are_all_known {
                return Err(Error::Unsupported(
                    "an index points past its dictionary".into(),
                ));
            }
            self.left_in_page -= count;
            tested += count;
        }
        Ok(())
    }

    /// Advances past the next `count` indices, which the chunk must hold.
    pub fn skip(&mut self, mut count: usize) {
        while count > 0 {
            if self.left_in_page == 0 {
                let page = self
                    .pages
                    .next()
                    .expect("the chunk holds the rows asked for");
                self.left_in_page = page.header.num_values as usize;
                self.decoder = Some(HybridDecoder::new(self.chunk.slice_page_values(page)));
                continue;
            }
            let skipped = count.min(self.left_in_page);
            self.decoder.as_mut().expect("a page is open").skip(skipped);
            self.left_in_page -= skipped;
            count -= skipped;
        }
    }

    /// Appends to `out` the indices at `rows`, which are rows of the chunk
    /// in ascending order, counted from the reader's next row. Leaves the
    /// reader after the last of them.
    pub fn read_rows<T: Unpacked>(&mut self, rows: &[usize], out: &mut Vec<T>) {
        let mut next_row = 0;
        for &row in rows {
            self.skip(row - next_row);
            let mut index = [T::default()];
            self.read(&mut index);
            out.push(index[0]);
            next_row = row + 1;
        }
    }
}

/// How many indices a bit-packed run mostly holds: 63 groups of eight.
const USUAL_RUN_LEN: usize = 504;

/// Reads the dictionary index of any row of a dictionary-encoded column
/// chunk without decoding the rows around it. Cheapest when rows are asked
/// for in ascending order.
pub struct IndexPicker {
    pages: Vec<Bytes>,
    runs: Vec<PlacedRun>,
    /// The run the last row asked for lies in.
    cursor: usize,
}

impl IndexPicker {
    /// Fails for a chunk with a page that is not dictionary encoded or whose
    /// indices are wider than 32 bits.
    pub fn new(chunk: &ColumnChunkPages) -> Result<Self, Error> {
        Self::new_placing_through(chunk, usize::MAX)
    }

    /// [`Self::new`] for a picker that is asked for no row past `last_row`:
    /// the runs after that row's are not looked for.
    pub fn new_placing_through(chunk: &ColumnChunkPages, last_row: usize) -> Result<Self, Error> {
        IndexReader::new(chunk, 32)?;
        let mut pages = Vec::with_capacity(chunk.pages.len());
        // A run mostly holds as many indices as a header of one byte counts.
        let value_count: usize = chunk
            .pages
            .iter()
            .map(|page| page.header.num_values as usize)
            .sum();
        let placed_count = value_count.min(last_row.saturating_add(1));
        let mut runs = Vec::with_capacity(placed_count / USUAL_RUN_LEN + chunk.pages.len() + 1);
        let mut first_row = 0;
        for (index, page) in chunk.pages.iter().enumerate() {
            let body = chunk.slice_page_values(page);
            let value_count = page.header.num_values as usize;
            HybridDecoder::place_runs(
                body.clone(),
                index,
                first_row,
                value_count,
                last_row,
                &mut runs,
            )
            .map_err(Error::Unsupported)?;
            pages.push(body);
            first_row += value_count;
        }
        Ok(Self {
            pages,
            runs,
            cursor: 0,
        })
    }

    /// Moves the cursor to the run `row` lies in.
    #[inline(always)]
    fn find_run(&mut self, row: usize) -> &PlacedRun {
        if row < self.runs[self.cursor].first_row {
            self.cursor = self.runs.partition_point(|run| run.end_row <= row);
        }
        while row >= self.runs[self.cursor].end_row {
            self.cursor += 1;
        }
        &self.runs[self.cursor]
    }

    /// The index at `row`, which the chunk must hold.
    #[inline(always)]
    pub fn pick(&mut self, row: usize) -> u32 {
        let run = self.find_run(row);
        match run.values {
            PlacedValues::Repeated(index) => index,
            PlacedValues::Packed {
                page,
                first_bit,
                width,
            } => {
                let bit = first_bit + (row - run.first_row) * width as usize;
                read_bits(&self.pages[page], bit, width) as u32
            }
        }
    }

    /// Prefetches the bytes the index at `row` is packed in, for a pick
    /// that follows later.
    #[inline(always)]
    pub fn prefetch(&mut self, row: usize) {
        let run = self.find_run(row);
        if let PlacedValues::Packed {
            page,
            first_bit,
            width,
        } = run.values
        {
            let bit = first_bit + (row - run.first_row) * width as usize;
            prefetch_range(&self.pages[page], bit / 8, 8);
        }
    }
}

/// The values of a `DELTA_BINARY_PACKED` 64-bit integer column chunk.
pub struct DeltaReader<'a> {
    chunk: &'a ColumnChunkPages,
    pages: std::slice::Iter<'a, DataPage>,
    decoder: Option<DeltaDecoder>,
    left_in_page: usize,
}

impl<'a> DeltaReader<'a> {
    /// Fails for a chunk with a page in another encoding.
    pub fn new(chunk: &'a ColumnChunkPages) -> Result<Self, Error> {
        for page in &chunk.pages {
            if page.header.encoding != Encoding::DELTA_BINARY_PACKED {
                return Err(Error::Unsupported(format!(
                    "expected delta-packed pages, found {}",
                    page.header.encoding
                )));
            }
        }
        Ok(Self {
            chunk,
            pages: chunk.pages.iter(),
            decoder: None,
            left_in_page: 0,
        })
    }

    /// Decodes the next `out.len()` values. The chunk must hold them.
    #[inline]
    pub fn read(&mut self, out: &mut [i64]) {
        let mut filled = 0;
        while filled < out.len() {
            if self.left_in_page == 0 {
                let page = self
                    .pages
                    .next()
                    .expect("the chunk holds the rows asked for");
                self.left_in_page = page.header.num_values as usize;
                self.decoder = Some(DeltaDecoder::new_from_parts(
                    self.chunk.list_page_value_parts(page),
                ));
                continue;
            }
            let count = (out.len() - filled).min(self.left_in_page);
            self.decoder
                .as_mut()
                .expect("a page is open")
                .read(&mut out[filled..filled + count]);
            self.left_in_page -= count;
            filled += count;
        }
        // The caller's next batch is most likely this size again.
        if let Some(decoder) = &self.decoder {
            decoder.prefetch_next(out.len().min(self.left_in_page));
        }
    }

    /// Decodes the next `out.len()` values of a chunk whose values all lie in
    /// `0..=u32::MAX`. The chunk must hold them.
    #[inline]
    pub fn read_u32(&mut self, out: &mut [u32]) {
        let mut filled = 0;
        while filled < out.len() {
            if self.left_in_page == 0 {
                let page = self
                    .pages
                    .next()
                    .expect("the chunk holds the rows asked for");
                self.left_in_page = page.header.num_values as usize;
                self.decoder = Some(DeltaDecoder::new_from_parts(
                    self.chunk.list_page_value_parts(page),
                ));
                continue;
            }
            let count = (out.len() - filled).min(self.left_in_page);
            self.decoder
                .as_mut()
                .expect("a page is open")
                .read_u32(&mut out[filled..filled + count]);
            self.left_in_page -= count;
            filled += count;
        }
        // The caller's next batch is most likely this size again.
        if let Some(decoder) = &self.decoder {
            decoder.prefetch_next(out.len().min(self.left_in_page));
        }
    }
}

/// The values of a `DELTA_LENGTH_BYTE_ARRAY` column chunk, with every
/// value's place worked out up front so that any row's value can be taken.
/// How many lengths of a page of byte arrays are decoded at a time.
const LENGTHS_TOGETHER: usize = 1024;

/// A search for a needle in the bytes of a page that memory holds in
/// parts, from the start of the page on.
struct PartsSearch<'a> {
    finder: &'a memchr::memmem::Finder<'a>,
    needle_len: usize,
    parts: &'a [Bytes],
    /// The part searched now, and where in the page it starts.
    part: usize,
    part_start: usize,
}

impl PartsSearch<'_> {
    /// Where in the page the needle first starts at or after `from`, which
    /// is not before where an earlier search was asked to start.
    fn find_from(&mut self, from: usize) -> Option<usize> {
        loop {
            let part = self.parts.get(self.part)?;
            let part_end = self.part_start + part.len();
            if from < part_end {
                let offset = from.saturating_sub(self.part_start);
                if let Some(found) = self.finder.find(&part[offset..]) {
                    return Some(self.part_start + offset + found);
                }
                // A needle that starts in this part and ends in a later
                // one starts in the part's last bytes, one fewer than the
                // needle has: they are copied before as many of the bytes
                // that follow.
                let seam_start = offset.max(part.len().saturating_sub(self.needle_len - 1));
                let mut seam = part[seam_start..].to_vec();
                let seam_end = seam.len() + self.needle_len - 1;
                for later in &self.parts[self.part + 1..] {
                    let taken = (seam_end - seam.len()).min(later.len());
                    seam.extend_from_slice(&later[..taken]);
                }
                if let Some(found) = self.finder.find(&seam) {
                    return Some(self.part_start + seam_start + found);
                }
            }
            self.part_start = part_end;
            self.part += 1;
        }
    }
}

pub struct ByteArrayChunk {
    pages: Vec<ByteArrayPage>,
}

struct ByteArrayPage {
    first_row: usize,
    /// The page's values end to end, after its packed lengths.
    bytes: Bytes,
    /// Where each value ends in `bytes`; a value starts where the one before
    /// it ends.
    ends: Vec<u32>,
}

impl ByteArrayChunk {
    /// Fails for a chunk with a page in another encoding.
    pub fn read(chunk: &ColumnChunkPages) -> Result<Self, Error> {
        let mut pages = Vec::with_capacity(chunk.pages.len());
        let mut first_row = 0;
        let mut lengths = Vec::new();
        for page in &chunk.pages {
            if page.header.encoding != Encoding::DELTA_LENGTH_BYTE_ARRAY {
                return Err(Error::Unsupported(format!(
                    "expected length-prefixed delta pages, found {}",
                    page.header.encoding
                )));
            }
            let body = chunk.slice_page_values(page);
            let mut decoder = DeltaDecoder::new(body.clone());
            lengths.clear();
            lengths.resize(page.header.num_values as usize, 0i64);
            decoder.read(&mut lengths);
            let mut end = 0u32;
            let ends = lengths
                .iter()
                .map(|length| {
                    end += *length as u32;
                    end
                })
                .collect();
            pages.push(ByteArrayPage {
                first_row,
                bytes: body.slice(decoder.find_end()..),
                ends,
            });
            first_row += lengths.len();
        }
        Ok(Self { pages })
    }

    /// Every value, in row order.
    pub fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.pages.iter().flat_map(|page| {
            let mut start = 0;
            page.ends.iter().map(move |end| {
                let value = &page.bytes[start..*end as usize];
                start = *end as usize;
                value
            })
        })
    }

    /// The values at `rows` of `chunk`: rows of the chunk in ascending
    /// order. Only these values' bytes are copied, wherever memory holds
    /// them: for a few values of pages too large to bring together.
    pub fn read_rows(chunk: &ColumnChunkPages, rows: &[usize]) -> Result<Vec<Vec<u8>>, Error> {
        let mut values = Vec::with_capacity(rows.len());
        let mut first_row = 0;
        let mut lengths = Vec::new();
        for page in &chunk.pages {
            if page.header.encoding != Encoding::DELTA_LENGTH_BYTE_ARRAY {
                return Err(Error::Unsupported(format!(
                    "expected length-prefixed delta pages, found {}",
                    page.header.encoding
                )));
            }
            let value_count = page.header.num_values as usize;
            let rows_in_page = rows[values.len()..]
                .iter()
                .take_while(|row| **row < first_row + value_count)
                .count();
            if rows_in_page > 0 {
                let parts = chunk.list_page_value_parts(page);
                let mut decoder = DeltaDecoder::new_from_parts(parts.clone());
                lengths.clear();
                lengths.resize(value_count, 0i64);
                decoder.read(&mut lengths);
                // Where the next value to copy starts in the page, having
                // added up the lengths of the values before `summed`.
                let mut start = decoder.find_end();
                let mut summed = 0;
                for row in &rows[values.len()..values.len() + rows_in_page] {
                    let value = row - first_row;
                    start += lengths[summed..value].iter().sum::<i64>() as usize;
                    summed = value;
                    let length = lengths[value] as usize;
                    let mut copied = Vec::with_capacity(length);
                    let mut offset_in_part = start;
                    for part in &parts {
                        if offset_in_part >= part.len() {
                            offset_in_part -= part.len();
                            continue;
                        }
                        let end = (offset_in_part + length - copied.len()).min(part.len());
                        copied.extend_from_slice(&part[offset_in_part..end]);
                        offset_in_part = 0;
                        if copied.len() == length {
                            break;
                        }
                    }
                    values.push(copied);
                }
            }
            first_row += value_count;
        }
        Ok(values)
    }

    /// Appends to `rows` the rows of `chunk` whose value holds `needle`,
    /// which is not empty, in ascending order. A page's values are searched
    /// as they lie end to end, not one by one, and where memory holds them:
    /// only the few bytes around the seam between two parts are copied.
    /// Fails for a chunk with a page in another encoding.
    pub fn find_rows_holding(
        chunk: &ColumnChunkPages,
        needle: &[u8],
        rows: &mut Vec<usize>,
    ) -> Result<(), Error> {
        let finder = memchr::memmem::Finder::new(needle);
        let mut first_row = 0;
        let mut lengths = Vec::new();
        let mut ends = Vec::new();
        for page in &chunk.pages {
            if page.header.encoding != Encoding::DELTA_LENGTH_BYTE_ARRAY {
                return Err(Error::Unsupported(format!(
                    "expected length-prefixed delta pages, found {}",
                    page.header.encoding
                )));
            }
            let value_count = page.header.num_values as usize;
            let parts = chunk.list_page_value_parts(page);
            let mut decoder = DeltaDecoder::new_from_parts(parts.clone());
            // Where each value ends, counted from the start of the first:
            // the lengths are added up as they are decoded, a few at a
            // time.
            lengths.resize(LENGTHS_TOGETHER, 0i64);
            ends.clear();
            let mut end = 0u32;
            while ends.len() < value_count {
                let decoded = &mut lengths[..LENGTHS_TOGETHER.min(value_count - ends.len())];
                decoder.read(decoded);
                ends.extend(decoded.iter().map(|length| {
                    end += *length as u32;
                    end
                }));
            }
            let values_start = decoder.find_end();
            let mut searched = values_start;
            let mut search = PartsSearch {
                finder: &finder,
                needle_len: needle.len(),
                parts: &parts,
                part: 0,
                part_start: 0,
            };
            // The first value that ends after `searched`.
            let mut value = 0;
            while let Some(start) = search.find_from(searched) {
                // The value is mostly a few after the one found last.
                while ends
                    .get(value)
                    .is_some_and(|end| values_start + *end as usize <= start)
                {
                    value += 1;
                }
                let Some(value_end) = ends.get(value).map(|end| values_start + *end as usize)
                else {
                    break;
                };
                if start + needle.len() <= value_end {
                    rows.push(first_row + value);
                    searched = value_end;
                } else {
                    // Found across the end of one value and the start of
                    // the next.
                    searched = start + 1;
                }
            }
            first_row += value_count;
        }
        Ok(())
    }

    /// The value of row `row`, which the chunk must hold.
    pub fn read_value(&self, row: usize) -> &[u8] {
        let page_index = self.pages.partition_point(|page| page.first_row <= row) - 1;
        let page = &self.pages[page_index];
        let value = row - page.first_row;
        let start = if value == 0 { 0 } else { page.ends[value - 1] };
        &page.bytes[start as usize..page.ends[value] as usize]
    }
}

impl DeltaReader<'_> {
    /// Appends to `out` the values at `rows`, which are rows of the chunk in
    /// ascending order, counted from the reader's next row. Decodes up to
    /// the last of them and leaves the reader after it.
    pub fn read_rows(&mut self, rows: &[usize], out: &mut Vec<i64>) {
        self.pick_rows(rows, Self::read, out);
    }

    /// [`Self::read_rows`] for a chunk whose values all lie in
    /// `0..=u32::MAX` and rows in strictly ascending order. The values
    /// between the rows are added up without being told apart.
    pub fn read_u32_rows(&mut self, rows: &[usize], out: &mut Vec<u32>) {
        // The row of the reader's next value.
        let mut next_row = 0;
        let mut picked = 0;
        while picked < rows.len() {
            if self.left_in_page == 0 {
                let page = self
                    .pages
                    .next()
                    .expect("the chunk holds the rows asked for");
                self.left_in_page = page.header.num_values as usize;
                self.decoder = Some(DeltaDecoder::new_from_parts(
                    self.chunk.list_page_value_parts(page),
                ));
            }
            let page_end = next_row + self.left_in_page;
            let in_page = rows[picked..].partition_point(|row| *row < page_end);
            let Some(last_row) = in_page.checked_sub(1).map(|last| rows[picked + last]) else {
                // None of the page's values left is wanted.
                next_row = page_end;
                self.left_in_page = 0;
                continue;
            };
            self.decoder
                .as_mut()
                .expect("a page is open")
                .read_u32_rows(&rows[picked..picked + in_page], next_row, out);
            self.left_in_page -= last_row + 1 - next_row;
            next_row = last_row + 1;
            picked += in_page;
        }
    }

    fn pick_rows<T: Copy + Default>(
        &mut self,
        rows: &[usize],
        read: fn(&mut Self, &mut [T]),
        out: &mut Vec<T>,
    ) {
        const BATCH_ROWS: usize = 2048;
        let Some(&last_row) = rows.last() else {
            return;
        };
        let mut batch = [T::default(); BATCH_ROWS];
        let mut batch_start = 0;
        let mut picked = 0;
        while batch_start <= last_row {
            let count = (last_row + 1 - batch_start).min(BATCH_ROWS);
            read(self, &mut batch[..count]);
            while picked < rows.len() && rows[picked] < batch_start + count {
                out.push(batch[rows[picked] - batch_start]);
                picked += 1;
            }
            batch_start += count;
        }
    }
}

impl ColumnChunkPages {
    fn dictionary_bytes(&self) -> Result<(usize, &[u8]), Error> {
        let (entries, bytes) = self
            .dictionary
            .as_ref()
            .ok_or_else(|| Error::Unsupported("the chunk has no dictionary page".into()))?;
        Ok((*entries, bytes))
    }

    /// The entries of a dictionary of 64-bit integers.
    pub fn read_i64_dictionary(&self) -> Result<Vec<i64>, Error> {
        let (entries, bytes) = self.dictionary_bytes()?;
        if bytes.len() != entries * 8 {
            return Err(Error::Unsupported(
                "the dictionary is not plain 64-bit integers".into(),
            ));
        }
        Ok(bytes
            .chunks_exact(8)
            .map(|entry| i64::from_le_bytes(entry.try_into().unwrap()))
            .collect())
    }

    /// The entries of a dictionary of 32-bit integers.
    pub fn read_i32_dictionary(&self) -> Result<Vec<i32>, Error> {
        let (entries, bytes) = self.dictionary_bytes()?;
        if bytes.len() != entries * 4 {
            return Err(Error::Unsupported(
                "the dictionary is not plain 32-bit integers".into(),
            ));
        }
        Ok(bytes
            .chunks_exact(4)
            .map(|entry| i32::from_le_bytes(entry.try_into().unwrap()))
            .collect())
    }

    /// The entries of a dictionary of byte arrays.
    pub fn read_byte_array_dictionary(&self) -> Result<Vec<&[u8]>, Error> {
        let (entries, bytes) = self.dictionary_bytes()?;
        let mut values = Vec::with_capacity(entries);
        let mut position = 0;
        for _ in 0..entries {
            let malformed = || Error::Unsupported("the dictionary is not plain byte arrays".into());
            let length_bytes = bytes.get(position..position + 4).ok_or_else(malformed)?;
            let length = u32::from_le_bytes(length_bytes.try_into().unwrap()) as usize;
            position += 4;
            values.push(
                bytes
                    .get(position..position + length)
                    .ok_or_else(malformed)?,
            );
            position += length;
        }
        Ok(values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chosen_rows_are_read_from_a_delta_chunk() {
        // Twenty values from 5 in steps of 3: blocks of 8 whose differences
        // all equal the block's smallest, so none are packed.
        let page = vec![8, 2, 20, 10, 6, 0, 0, 6, 0, 0, 6, 0, 0];
        let chunk =
            ColumnChunkPages::from_page_bodies(vec![(Encoding::DELTA_BINARY_PACKED, 20, page)]);
        let mut values = Vec::new();

        DeltaReader::new(&chunk)
            .unwrap()
            .read_rows(&[0, 7, 19], &mut values);

        assert_eq!(values, [5, 26, 62]);
    }

    #[test]
    fn chosen_rows_are_read_from_the_pages_of_a_delta_chunk() {
        // Two pages of twenty values each, from 5 and from 100 in steps of 3.
        let first = vec![8, 2, 20, 10, 6, 0, 0, 6, 0, 0, 6, 0, 0];
        let second = vec![8, 2, 20, 200, 1, 6, 0, 0, 6, 0, 0, 6, 0, 0];
        let chunk = ColumnChunkPages::from_page_bodies(vec![
            (Encoding::DELTA_BINARY_PACKED, 20, first),
            (Encoding::DELTA_BINARY_PACKED, 20, second),
        ]);
        let mut values = Vec::new();

        DeltaReader::new(&chunk)
            .unwrap()
            .read_u32_rows(&[0, 7, 19, 20, 39], &mut values);

        assert_eq!(values, [5, 26, 62, 100, 157]);
    }

    #[test]
    fn chosen_rows_are_read_from_an_index_chunk() {
        // Three-bit indices: a run of six 5s, then eight packed 0..=7.
        let page = vec![3, 12, 5, 3, 0b1000_1000, 0b1100_0110, 0b1111_1010];
        let chunk = ColumnChunkPages::from_page_bodies(vec![(Encoding::RLE_DICTIONARY, 14, page)]);
        let mut indices: Vec<u8> = Vec::new();

        IndexReader::new(&chunk, 8)
            .unwrap()
            .read_rows(&[1, 6, 9, 13], &mut indices);

        assert_eq!(indices, [5, 0, 3, 7]);
    }

    #[test]
    fn any_index_of_a_chunk_is_picked() {
        // Three-bit indices: a run of six 5s, then eight packed 0..=7.
        let page = vec![3, 12, 5, 3, 0b1000_1000, 0b1100_0110, 0b1111_1010];
        let chunk = ColumnChunkPages::from_page_bodies(vec![(Encoding::RLE_DICTIONARY, 14, page)]);
        let mut picker = IndexPicker::new(&chunk).unwrap();

        let picked = [13, 2, 6, 9].map(|row| picker.pick(row));

        assert_eq!(picked, [7, 5, 0, 3]);
    }

    #[test]
    fn an_index_is_picked_of_a_chunk_placed_up_to_a_row() {
        // Three-bit indices: a run of six 5s, then eight packed 0..=7.
        let page = vec![3, 12, 5, 3, 0b1000_1000, 0b1100_0110, 0b1111_1010];
        let chunk = ColumnChunkPages::from_page_bodies(vec![(Encoding::RLE_DICTIONARY, 14, page)]);
        let mut picker = IndexPicker::new_placing_through(&chunk, 3).unwrap();

        let picked = [0, 3].map(|row| picker.pick(row));

        assert_eq!(picked, [5, 5]);
    }

    #[test]
    fn chosen_rows_of_a_byte_array_chunk_are_read() {
        // Lengths 1, 3, 2 and then, in a second page, a single 2.
        let mut first_page = vec![8, 2, 3, 2, 1, 8, 8, 3, 0, 0, 0];
        first_page.extend_from_slice(b"abbbcc");
        let mut second_page = vec![8, 2, 1, 4];
        second_page.extend_from_slice(b"zz");
        let chunk = ColumnChunkPages::from_page_bodies(vec![
            (Encoding::DELTA_LENGTH_BYTE_ARRAY, 3, first_page),
            (Encoding::DELTA_LENGTH_BYTE_ARRAY, 1, second_page),
        ]);

        let values = ByteArrayChunk::read_rows(&chunk, &[1, 2, 3]).unwrap();

        assert_eq!(values, [b"bbb".to_vec(), b"cc".to_vec(), b"zz".to_vec()]);
    }

    #[test]
    fn the_rows_whose_value_holds_a_word_are_found() {
        // Lengths 1, 3, 2 and then, in a second page, a single 2.
        let mut first_page = vec![8, 2, 3, 2, 1, 8, 8, 3, 0, 0, 0];
        first_page.extend_from_slice(b"abbbcc");
        let mut second_page = vec![8, 2, 1, 4];
        second_page.extend_from_slice(b"bc");
        let chunk = ColumnChunkPages::from_page_bodies(vec![
            (Encoding::DELTA_LENGTH_BYTE_ARRAY, 3, first_page),
            (Encoding::DELTA_LENGTH_BYTE_ARRAY, 1, second_page),
        ]);
        let mut rows_with_b = Vec::new();
        let mut rows_with_bc = Vec::new();

        ByteArrayChunk::find_rows_holding(&chunk, b"b", &mut rows_with_b).unwrap();
        ByteArrayChunk::find_rows_holding(&chunk, b"bc", &mut rows_with_bc).unwrap();

        assert_eq!(rows_with_b, [1, 3]);
        assert_eq!(rows_with_bc, [3]);
    }

    #[test]
    fn a_word_that_starts_inside_one_found_across_two_values_is_found() {
        // Lengths 2, 3: the values "ba" and "aab".
        let mut page = vec![8, 2, 2, 4, 2, 0, 0];
        page.extend_from_slice(b"baaab");
        let chunk =
            ColumnChunkPages::from_page_bodies(vec![(Encoding::DELTA_LENGTH_BYTE_ARRAY, 2, page)]);
        let mut rows_with_aa = Vec::new();

        ByteArrayChunk::find_rows_holding(&chunk, b"aa", &mut rows_with_aa).unwrap();

        assert_eq!(rows_with_aa, [1]);
    }

    #[test]
    fn a_word_is_found_across_the_parts_memory_holds_a_page_in() {
        // Lengths 1, 3, 2: the values "a", "bbb" and "cc".
        let mut page = vec![8, 2, 3, 2, 1, 8, 8, 3, 0, 0, 0];
        page.extend_from_slice(b"abbbcc");
        let parts = page.chunks(2).map(<[u8]>::to_vec).collect();
        let chunk =
            ColumnChunkPages::from_page_parts(vec![(Encoding::DELTA_LENGTH_BYTE_ARRAY, 3, parts)]);
        let mut rows_with_bbb = Vec::new();
        let mut rows_with_bc = Vec::new();

        ByteArrayChunk::find_rows_holding(&chunk, b"bbb", &mut rows_with_bbb).unwrap();
        ByteArrayChunk::find_rows_holding(&chunk, b"bc", &mut rows_with_bc).unwrap();

        assert_eq!(rows_with_bbb, [1]);
        assert_eq!(rows_with_bc, [] as [usize; 0]);
    }

    #[test]
    fn any_row_of_a_byte_array_chunk_is_read() {
        // Lengths 1, 3, 2 and then, in a second page, a single 2.
        let mut first_page = vec![8, 2, 3, 2, 1, 8, 8, 3, 0, 0, 0];
        first_page.extend_from_slice(b"abbbcc");
        let mut second_page = vec![8, 2, 1, 4];
        second_page.extend_from_slice(b"zz");
        let chunk = ColumnChunkPages::from_page_bodies(vec![
            (Encoding::DELTA_LENGTH_BYTE_ARRAY, 3, first_page),
            (Encoding::DELTA_LENGTH_BYTE_ARRAY, 1, second_page),
        ]);

        let values = ByteArrayChunk::read(&chunk).unwrap();

        assert_eq!(values.read_value(1), b"bbb");
        assert_eq!(values.read_value(2), b"cc");
        assert_eq!(values.read_value(3), b"zz");
        let all: Vec<&[u8]> = values.iter().collect();
        assert_eq!(all, [&b"a"[..], b"bbb", b"cc", b"zz"]);
    }
}
