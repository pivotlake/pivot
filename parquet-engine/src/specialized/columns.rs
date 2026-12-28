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

/// How many values' ends are compared at once with a place found, to tell
/// which value the place is in.
const ENDS_TOGETHER: usize = 32;

/// How many bytes of a page are looked through for the places a word may
/// be at before those places are looked at: few enough for the bytes to
/// be at hand still.
const BYTES_PER_STRETCH: usize = 16 << 10;

/// A word looked for in bytes. Three of its bytes are looked for first,
/// in many places at a time; the word is compared whole only where those
/// are.
struct Word<'a> {
    bytes: &'a [u8],
    /// Where in the word the second byte looked for is: after the first,
    /// or the first itself in a word of one byte.
    second_offset: usize,
    /// The word's first bytes, eight at most, as one number, and which
    /// bits of eight bytes they take.
    head: u64,
    head_mask: u64,
}

impl<'a> Word<'a> {
    /// `bytes` is not empty.
    fn new(bytes: &'a [u8]) -> Self {
        let head_len = bytes.len().min(8);
        let mut head = [0; 8];
        head[..head_len].copy_from_slice(&bytes[..head_len]);
        Self {
            bytes,
            second_offset: bytes.len().min(2) - 1,
            head: u64::from_le_bytes(head),
            head_mask: u64::MAX >> (64 - 8 * head_len),
        }
    }

    /// Whether `bytes` starts with the word.
    #[inline]
    fn starts(&self, bytes: &[u8]) -> bool {
        match bytes.first_chunk::<8>() {
            Some(first_bytes) => {
                (u64::from_le_bytes(*first_bytes) ^ self.head) & self.head_mask == 0
                    && (self.bytes.len() <= 8
                        || bytes.len() >= self.bytes.len()
                            && bytes[8..self.bytes.len()] == self.bytes[8..])
            }
            None => bytes.len() >= self.bytes.len() && bytes[..self.bytes.len()] == *self.bytes,
        }
    }

    /// Whether `bytes` has, from `place` on, the three bytes of the word
    /// that are looked for first. The word's length from `place` is
    /// inside `bytes`.
    #[inline]
    fn may_be_at(&self, bytes: &[u8], place: usize) -> bool {
        let last_offset = self.bytes.len() - 1;
        bytes[place] == self.bytes[0]
            && bytes[place + self.second_offset] == self.bytes[self.second_offset]
            && bytes[place + last_offset] == self.bytes[last_offset]
    }

    /// Appends to `places` every place from `from` to before `to` where
    /// the word may be in `bytes`, in ascending order, each raised by
    /// `base`. The word's length from every such place is inside `bytes`.
    /// The bytes are looked at 64 at a time, and what is done for 64 of
    /// them does not depend on where the word may be among them.
    fn list_possible_places(
        &self,
        bytes: &[u8],
        from: usize,
        to: usize,
        base: usize,
        places: &mut Vec<usize>,
    ) {
        let last_offset = self.bytes.len() - 1;
        assert!(from >= to || to + last_offset <= bytes.len());
        #[cfg_attr(not(target_arch = "aarch64"), allow(unused_mut))]
        let mut at = from;
        #[cfg(target_arch = "aarch64")]
        // SAFETY: each load reads sixteen bytes that start at most 48
        // after `at + last_offset`, and `at + 64 + last_offset` is not
        // past `to + last_offset`, which is inside `bytes`. There is room
        // in `places` for a place a byte looked at, and two more.
        unsafe {
            use std::arch::aarch64::*;
            places.reserve(to.saturating_sub(from) + 2);
            let mut place_count = places.len();
            let places_start = places.as_mut_ptr();
            let firsts = vdupq_n_u8(self.bytes[0]);
            let seconds = vdupq_n_u8(self.bytes[self.second_offset]);
            let lasts = vdupq_n_u8(self.bytes[last_offset]);
            let bit_of_each_byte: [u8; 16] =
                [1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128];
            let bit_of_each_byte = vld1q_u8(bit_of_each_byte.as_ptr());
            // For sixteen places, the bit of each one the word may be at.
            let find_in_sixteen = |at: usize| {
                let start = bytes.as_ptr().add(at);
                let are_first = vceqq_u8(vld1q_u8(start), firsts);
                let are_second = vceqq_u8(vld1q_u8(start.add(self.second_offset)), seconds);
                let are_last = vceqq_u8(vld1q_u8(start.add(last_offset)), lasts);
                vandq_u8(
                    vandq_u8(are_first, are_second),
                    vandq_u8(are_last, bit_of_each_byte),
                )
            };
            while at + 64 <= to {
                // The bits of 64 places are added up into one number.
                let low_half = vpaddq_u8(find_in_sixteen(at), find_in_sixteen(at + 16));
                let high_half = vpaddq_u8(find_in_sixteen(at + 32), find_in_sixteen(at + 48));
                let quarters = vpaddq_u8(low_half, high_half);
                let found = vgetq_lane_u64(vreinterpretq_u64_u8(vpaddq_u8(quarters, quarters)), 0);
                // There are mostly none or one: two are written whatever
                // there are, and only the ones there are are counted.
                let after_first = found & found.wrapping_sub(1);
                let first_place = base + at + found.trailing_zeros() as usize;
                let second_place = base + at + after_first.trailing_zeros() as usize;
                places_start.add(place_count).write(first_place);
                places_start.add(place_count + 1).write(second_place);
                let found_count = found.count_ones() as usize;
                if found_count > 2 {
                    let mut left = after_first & (after_first - 1);
                    let mut written = place_count + 2;
                    while left != 0 {
                        let place = base + at + left.trailing_zeros() as usize;
                        places_start.add(written).write(place);
                        written += 1;
                        left &= left - 1;
                    }
                }
                place_count += found_count;
                at += 64;
            }
            places.set_len(place_count);
        }
        for place in at..to {
            if self.may_be_at(bytes, place) {
                places.push(base + place);
            }
        }
    }

    /// The first place from `from` on where `bytes` has the word, whole
    /// before `to`.
    fn find_between(&self, bytes: &[u8], from: usize, to: usize) -> Option<usize> {
        // The first place the word does not fit at before `to`.
        let places_end = (to + 1).saturating_sub(self.bytes.len());
        #[cfg_attr(not(target_arch = "aarch64"), allow(unused_mut))]
        let mut at = from;
        #[cfg(target_arch = "aarch64")]
        // SAFETY: each load reads sixteen bytes that start at most
        // `last_offset` after `at`, and end inside `bytes`.
        unsafe {
            use std::arch::aarch64::*;
            let last_offset = self.bytes.len() - 1;
            let firsts = vdupq_n_u8(self.bytes[0]);
            let seconds = vdupq_n_u8(self.bytes[self.second_offset]);
            let lasts = vdupq_n_u8(self.bytes[last_offset]);
            while at < places_end && at + last_offset + 16 <= bytes.len() {
                let start = bytes.as_ptr().add(at);
                let are_first = vceqq_u8(vld1q_u8(start), firsts);
                let are_second = vceqq_u8(vld1q_u8(start.add(self.second_offset)), seconds);
                let are_last = vceqq_u8(vld1q_u8(start.add(last_offset)), lasts);
                let found = vandq_u8(vandq_u8(are_first, are_second), are_last);
                // Four bits a place, of which one is kept.
                let narrowed = vshrn_n_u16(vreinterpretq_u16_u8(found), 4);
                let mut found =
                    vget_lane_u64(vreinterpret_u64_u8(narrowed), 0) & 0x8888_8888_8888_8888;
                let places_left = places_end - at;
                if places_left < 16 {
                    found &= (1 << (4 * places_left)) - 1;
                }
                while found != 0 {
                    let place = at + found.trailing_zeros() as usize / 4;
                    if self.starts(&bytes[place..]) {
                        return Some(place);
                    }
                    found &= found - 1;
                }
                at += 16;
            }
        }
        (at..places_end)
            .find(|place| self.may_be_at(bytes, *place) && self.starts(&bytes[*place..]))
    }
}

/// The last parts of the parts memory holds a page in.
struct PageParts<'a> {
    parts: &'a [Bytes],
    /// Where in the page the first of them starts.
    start: usize,
}

impl PageParts<'_> {
    /// The page's bytes from `from` to `to`, neither before the parts nor
    /// past them: as memory holds them when one part has them all, copied
    /// to `copied` otherwise.
    fn read_span<'b>(&'b self, from: usize, to: usize, copied: &'b mut Vec<u8>) -> &'b [u8] {
        let mut part = 0;
        let mut part_start = self.start;
        while from >= part_start + self.parts[part].len() && part + 1 < self.parts.len() {
            part_start += self.parts[part].len();
            part += 1;
        }
        let offset = from - part_start;
        if to - part_start <= self.parts[part].len() {
            return &self.parts[part][offset..to - part_start];
        }
        copied.clear();
        copied.extend_from_slice(&self.parts[part][offset..]);
        for later in &self.parts[part + 1..] {
            let taken = (to - from - copied.len()).min(later.len());
            copied.extend_from_slice(&later[..taken]);
        }
        copied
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

    /// Appends to `rows` the rows of `chunk` whose value holds `words` one
    /// after another, none inside another, in ascending order. There is at
    /// least one word and none is empty. A page's values are looked
    /// through for the first word as they lie end to end, not one by one,
    /// and where memory holds them: only the few bytes around the seam
    /// between two parts are copied. The other words are looked for in a
    /// value that has the first. Fails for a chunk with a page in another
    /// encoding.
    pub fn find_rows_holding(
        chunk: &ColumnChunkPages,
        words: &[impl AsRef<[u8]>],
        rows: &mut Vec<usize>,
    ) -> Result<(), Error> {
        let word = Word::new(words[0].as_ref());
        let later_words: Vec<Word<'_>> = words[1..]
            .iter()
            .map(|word| Word::new(word.as_ref()))
            .collect();
        let mut possible_places = Vec::new();
        let mut copied = Vec::new();
        let mut first_row = 0;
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
            // time. After the values' ends come as many that no place is
            // past as are looked at together.
            ends.clear();
            ends.resize(value_count + ENDS_TOGETHER, u32::MAX);
            let mut end = 0u32;
            for lengths in ends[..value_count].chunks_mut(LENGTHS_TOGETHER) {
                decoder.read_u32(lengths);
                for length in lengths {
                    end += *length;
                    *length = end;
                }
            }
            let values_start = decoder.find_end();
            let values_end = values_start + end as usize;
            // The word is not looked for before this place: values that
            // hold it are passed whole.
            let mut searched = values_start;
            // The first value that ends after the last place looked at.
            let mut value = 0;
            let mut part_start = 0;
            for (part_index, part) in parts.iter().enumerate() {
                let part_end = (part_start + part.len()).min(values_end);
                let page_parts = PageParts {
                    parts: &parts[part_index..],
                    start: part_start,
                };
                // The word's length from a part's last places is not
                // inside the part.
                let whole_end = part_end.saturating_sub(word.bytes.len() - 1);
                let mut stretch_start = values_start.max(part_start);
                while stretch_start < part_end {
                    let stretch_end = (stretch_start + BYTES_PER_STRETCH).min(part_end);
                    possible_places.clear();
                    let listed_end = stretch_end.min(whole_end).max(stretch_start);
                    word.list_possible_places(
                        part,
                        stretch_start - part_start,
                        listed_end - part_start,
                        part_start,
                        &mut possible_places,
                    );
                    possible_places.extend(listed_end..stretch_end);
                    for place in &possible_places {
                        let place = *place;
                        let word_end = place + word.bytes.len();
                        if place < searched || word_end > values_end {
                            continue;
                        }
                        let is_word = if word_end <= part_end {
                            word.starts(&part[place - part_start..])
                        } else {
                            word.starts(page_parts.read_span(place, word_end, &mut copied))
                        };
                        if !is_word {
                            continue;
                        }
                        // The value is mostly a few after the one found
                        // last: the ends are passed a few at a time, with
                        // no guess at which of them is the last one passed.
                        let place_in_values = (place - values_start) as u32;
                        loop {
                            let ends_ahead: &[u32; ENDS_TOGETHER] = ends
                                [value..value + ENDS_TOGETHER]
                                .try_into()
                                .expect("as many ends as are looked at together");
                            let passed = ends_ahead
                                .iter()
                                .filter(|end| **end <= place_in_values)
                                .count();
                            value += passed;
                            if passed < ENDS_TOGETHER {
                                break;
                            }
                        }
                        let value_end = values_start + ends[value] as usize;
                        // A word found across the end of one value and the
                        // start of the next is in neither.
                        if word_end > value_end {
                            continue;
                        }
                        // The words after the first are looked for after
                        // the first place the first is at: what follows a
                        // later place also follows that one.
                        let (rest, mut rest_start, rest_end) = if value_end <= part_end {
                            (&part[..], word_end - part_start, value_end - part_start)
                        } else {
                            let rest = page_parts.read_span(word_end, value_end, &mut copied);
                            (rest, 0, rest.len())
                        };
                        let holds_later_words = later_words.iter().all(|later_word| {
                            later_word
                                .find_between(rest, rest_start, rest_end)
                                .is_some_and(|found| {
                                    rest_start = found + later_word.bytes.len();
                                    true
                                })
                        });
                        if holds_later_words {
                            rows.push(first_row + value);
                        }
                        searched = value_end;
                    }
                    stretch_start = stretch_end;
                }
                part_start += part.len();
            }
            first_row += value_count;
        }
        Ok(())
    }

    /// Appends to `rows` the rows of `chunk` whose value starts with
    /// `start`, which is not empty, in ascending order. Only the first
    /// bytes of each value are looked at, where memory holds them. Fails
    /// for a chunk with a page in another encoding.
    pub fn find_rows_starting(
        chunk: &ColumnChunkPages,
        start: &[u8],
        rows: &mut Vec<usize>,
    ) -> Result<(), Error> {
        let word = Word::new(start);
        let mut copied = Vec::new();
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
            let parts = chunk.list_page_value_parts(page);
            let mut decoder = DeltaDecoder::new_from_parts(parts.clone());
            lengths.clear();
            lengths.resize(value_count, 0u32);
            for lengths in lengths.chunks_mut(LENGTHS_TOGETHER) {
                decoder.read_u32(lengths);
            }
            // Where the next value starts in the page, and the part that
            // place is in.
            let mut value_start = decoder.find_end();
            let mut part_index = 0;
            let mut part_start = 0;
            for (value, length) in lengths.iter().enumerate() {
                let length = *length as usize;
                if length >= start.len() {
                    while value_start >= part_start + parts[part_index].len() {
                        part_start += parts[part_index].len();
                        part_index += 1;
                    }
                    let part = &parts[part_index];
                    let start_end = value_start + start.len();
                    let starts_with_it = if start_end <= part_start + part.len() {
                        word.starts(&part[value_start - part_start..])
                    } else {
                        let page_parts = PageParts {
                            parts: &parts[part_index..],
                            start: part_start,
                        };
                        word.starts(page_parts.read_span(value_start, start_end, &mut copied))
                    };
                    if starts_with_it {
                        rows.push(first_row + value);
                    }
                }
                value_start += length;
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

        ByteArrayChunk::find_rows_holding(&chunk, &[b"b"], &mut rows_with_b).unwrap();
        ByteArrayChunk::find_rows_holding(&chunk, &[b"bc"], &mut rows_with_bc).unwrap();

        assert_eq!(rows_with_b, [1, 3]);
        assert_eq!(rows_with_bc, [3]);
    }

    #[test]
    fn the_rows_whose_value_starts_with_given_bytes_are_found() {
        // Lengths 4, 4, 5: the values "abcd", "cdab" and "ababc".
        let mut page = vec![8, 2, 3, 8, 0, 8, 8, 0, 1, 0, 0];
        page.extend_from_slice(b"abcdcdabababc");
        let chunk =
            ColumnChunkPages::from_page_bodies(vec![(Encoding::DELTA_LENGTH_BYTE_ARRAY, 3, page)]);
        let mut rows_starting_ab = Vec::new();
        let mut rows_starting_ababc = Vec::new();

        ByteArrayChunk::find_rows_starting(&chunk, b"ab", &mut rows_starting_ab).unwrap();
        ByteArrayChunk::find_rows_starting(&chunk, b"ababc", &mut rows_starting_ababc).unwrap();

        assert_eq!(rows_starting_ab, [0, 2]);
        assert_eq!(rows_starting_ababc, [2]);
    }

    #[test]
    fn a_start_is_found_across_the_parts_memory_holds_a_page_in() {
        // Lengths 4, 4, 5: the values "abcd", "cdab" and "ababc".
        let mut page = vec![8, 2, 3, 8, 0, 8, 8, 0, 1, 0, 0];
        page.extend_from_slice(b"abcdcdabababc");
        let parts = page.chunks(3).map(<[u8]>::to_vec).collect();
        let chunk =
            ColumnChunkPages::from_page_parts(vec![(Encoding::DELTA_LENGTH_BYTE_ARRAY, 3, parts)]);
        let mut rows = Vec::new();

        ByteArrayChunk::find_rows_starting(&chunk, b"cda", &mut rows).unwrap();

        assert_eq!(rows, [1]);
    }

    #[test]
    fn the_rows_whose_value_holds_words_one_after_another_are_found() {
        // Lengths 4, 4, 5: the values "abcd", "cdab" and "ababc".
        let mut page = vec![8, 2, 3, 8, 0, 8, 8, 0, 1, 0, 0];
        page.extend_from_slice(b"abcdcdabababc");
        let parts = page.chunks(5).map(<[u8]>::to_vec).collect();
        let chunk =
            ColumnChunkPages::from_page_parts(vec![(Encoding::DELTA_LENGTH_BYTE_ARRAY, 3, parts)]);
        let mut rows = Vec::new();

        ByteArrayChunk::find_rows_holding(&chunk, &["ab", "c"], &mut rows).unwrap();

        assert_eq!(rows, [0, 2]);
    }

    #[test]
    fn a_word_that_starts_inside_one_found_across_two_values_is_found() {
        // Lengths 2, 3: the values "ba" and "aab".
        let mut page = vec![8, 2, 2, 4, 2, 0, 0];
        page.extend_from_slice(b"baaab");
        let chunk =
            ColumnChunkPages::from_page_bodies(vec![(Encoding::DELTA_LENGTH_BYTE_ARRAY, 2, page)]);
        let mut rows_with_aa = Vec::new();

        ByteArrayChunk::find_rows_holding(&chunk, &[b"aa"], &mut rows_with_aa).unwrap();

        assert_eq!(rows_with_aa, [1]);
    }

    #[test]
    fn a_word_is_found_in_values_of_many_bytes() {
        // Three values of a hundred bytes each.
        let mut page = vec![8, 2, 3, 200, 1, 0, 0, 0];
        let mut values = vec![b'.'; 300];
        values[70..74].copy_from_slice(b"word");
        values[120..124].copy_from_slice(b"wo.d");
        values[198..202].copy_from_slice(b"word");
        values[296..300].copy_from_slice(b"word");
        page.extend_from_slice(&values);
        let chunk = ColumnChunkPages::from_page_parts(vec![(
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
            3,
            vec![page],
        )]);
        let mut rows = Vec::new();

        ByteArrayChunk::find_rows_holding(&chunk, &["word"], &mut rows).unwrap();

        assert_eq!(rows, [0, 2]);
    }

    #[test]
    fn words_one_after_another_are_found_in_values_of_many_bytes() {
        // Three values of a hundred bytes each.
        let mut page = vec![8, 2, 3, 200, 1, 0, 0, 0];
        let mut values = vec![b'.'; 300];
        values[10..40].copy_from_slice(b"word.word.word.word.wo.d.later");
        values[150..154].copy_from_slice(b"word");
        values[197..207].copy_from_slice(b"laterlater");
        values[210..214].copy_from_slice(b"word");
        values[290..300].copy_from_slice(b"word.later");
        page.extend_from_slice(&values);
        let chunk = ColumnChunkPages::from_page_parts(vec![(
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
            3,
            vec![page],
        )]);
        let mut rows = Vec::new();

        ByteArrayChunk::find_rows_holding(&chunk, &["word", "later"], &mut rows).unwrap();

        assert_eq!(rows, [0, 2]);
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

        ByteArrayChunk::find_rows_holding(&chunk, &[b"bbb"], &mut rows_with_bbb).unwrap();
        ByteArrayChunk::find_rows_holding(&chunk, &[b"bc"], &mut rows_with_bc).unwrap();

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
