//! Decodes Parquet definition and repetition levels from RLE/bit-packed
//! hybrid streams.
//!
//! In Parquet, nullable columns prefix each data page with definition levels:
//! a row holds a value when its level equals the column's `max_def_level`, and
//! is null otherwise (an ancestor or the leaf is absent). The levels are
//! `bit_width`-bit values: one level for a directly-nullable column, but more
//! under nesting (e.g. a variant's shredded `typed_value` leaves), where a row
//! can be null at several depths.
//!
//! Lists also have a repetition stream. [`decode_list_levels`] keeps the
//! exact levels so the reader can locate row boundaries and rebuild offsets
//! before converting the definitions into a [`Presence`] bit per entry.
//!
//! For a flat column the result is one bit per row. For a column with
//! one level the stream is the presence bitmap itself, stored as runs the way
//! an RLE boolean page stores its values, and it is decoded a word at a time:
//! a repeated run shifts ones or zeros into the word, a bit-packed run shifts
//! its bytes in, and each full word is written whole. Nested levels are
//! extracted one at a time and compared to the maximum.

use bytes::Bytes;
use dispatch::arrays::{BitSink, append_bits, count_set, set_run};
use dispatch::memory::{MultiBufferReader, ReaderPosition};

use super::boolean::decode_varint;
use super::{Error, Result};
use crate::thrift::general::Encoding;
use crate::types::page::{DataPage, ListLevels};

/// Which rows of a page hold a value, one bit per row, `1` for present.
pub struct Presence {
    bytes: Vec<u8>,
    len: usize,
}

impl Presence {
    fn with_capacity(rows: usize) -> Self {
        Self {
            bytes: vec![0; rows.div_ceil(8)],
            len: 0,
        }
    }

    /// Repeated pages already have their levels decoded for row boundaries.
    pub fn from_levels(levels: &[u8], max: u8) -> Option<Self> {
        if levels.iter().all(|&level| level == max) {
            return None;
        }
        let mut presence = Self::with_capacity(levels.len());
        for (index, &level) in levels.iter().enumerate() {
            presence.bytes[index / 8] |= u8::from(level == max) << (index % 8);
        }
        presence.len = levels.len();
        Some(presence)
    }

    /// The bitmap's bytes, least significant bit first.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    #[cfg(test)]
    pub fn is_present(&self, row: usize) -> bool {
        (self.bytes[row / 8] >> (row % 8)) & 1 == 1
    }

    /// How many of the `count` rows from `row` on hold a value.
    pub fn count_present_in(&self, row: usize, count: usize) -> usize {
        count_set(&self.bytes, row, count)
    }

    fn count_present(&self) -> usize {
        self.bytes
            .iter()
            .map(|byte| byte.count_ones() as usize)
            .sum()
    }
}

impl BitSink for Presence {
    #[inline]
    fn append_bits(&mut self, src: &[u8], src_bit: usize, count: usize) {
        append_bits(&mut self.bytes, self.len, src, src_bit, count);
        self.len += count;
    }

    #[inline]
    fn append_run(&mut self, value: bool, count: usize) {
        if value {
            set_run(&mut self.bytes, self.len, count);
        }
        self.len += count;
    }
}

/// The byte length of a V1 level stream, excluding the prefix itself.
/// A prefix normally fits in one buffer. A split prefix may span up to four.
fn level_stream_length(reader: &mut MultiBufferReader, available: usize) -> Result<usize> {
    if available < 4 {
        return Err(Error::InvalidLevels("missing length"));
    }
    let len = if reader.remaining_in_cur() >= 4 {
        reader.read_u32_le()
    } else {
        u32::from_le_bytes(std::array::from_fn(|_| reader.read_u8()))
    } as usize;
    if len > available - 4 {
        return Err(Error::InvalidLevels("truncated level stream"));
    }
    Ok(len)
}

/// Decodes the definition levels at `position` in a page: the 4-byte length
/// prefix and the RLE/bit-packed hybrid stream after it, `num_values` levels
/// long. Leaves `position` at the values that follow the levels, which the
/// length places whatever padding the stream ends with.
///
/// Returns `None` when every row is present, so the caller takes the fast,
/// non-null decode path without a presence bitmap.
pub fn decode_def_levels(
    data: &[Bytes],
    position: &mut ReaderPosition,
    num_values: usize,
    max_def_level: i16,
) -> Result<Option<Presence>> {
    let levels_start = *position;
    let available = data[position.buffer_index..]
        .iter()
        .map(Bytes::len)
        .sum::<usize>()
        - position.offset;
    let mut reader = MultiBufferReader::new(data, position);
    let byte_len = level_stream_length(&mut reader, available)?;
    if num_values == 0 {
        reader.skip(byte_len);
        return Ok(None);
    }
    if byte_len == 0 {
        return Err(Error::InvalidLevels("empty level stream"));
    }
    let presence = if max_def_level == 1 {
        let presence = decode_one_bit_levels(data, position, num_values);
        // The stream is read until it has yielded every row, so one that
        // declares too few runs would read on into the values after it.
        if bytes_between(data, levels_start, *position) > 4 + byte_len {
            return Err(Error::InvalidLevels(
                "definition levels overrun their declared length",
            ));
        }
        presence
    } else {
        let mut presence = Presence::with_capacity(num_values);
        decode_nested_levels(
            &mut reader,
            num_values,
            byte_len,
            max_def_level,
            |value, count| presence.append_run(value == max_def_level as u32, count),
        )?;
        (presence.count_present() < num_values).then_some(presence)
    };
    *position = levels_start;
    MultiBufferReader::new(data, position).skip(4 + byte_len);
    Ok(presence)
}

/// Decodes `num_values` one-bit levels, the stream a column with one level
/// carries, into a [`Presence`], or `None` when every row is present. The
/// stream is the presence bitmap stored as runs, so the bits go through a
/// word that is written whole each time it fills: a repeated run is a shift
/// of ones or zeros, a bit-packed run a shift of its bytes.
///
/// Writers store a page without nulls as one repeated run of ones covering
/// every row, so that is read off the first header before any bitmap is
/// allocated; any other stream is decoded in full.
fn decode_one_bit_levels(
    data: &[Bytes],
    position: &mut ReaderPosition,
    num_values: usize,
) -> Option<Presence> {
    let first = read_run_header(data, position);
    if first.0 & 1 == 0 && first.1 && (first.0 >> 1) >= num_values {
        return None;
    }
    let mut presence = Presence::with_capacity(num_values);
    let mut bits = WordBits::over(&mut presence.bytes);
    let mut left = num_values;
    let mut pending = Some(first);
    while left > 0 {
        let (header, value) = pending
            .take()
            .unwrap_or_else(|| read_run_header(data, position));
        if header & 1 == 0 {
            let count = (header >> 1).min(left);
            bits.push_run(value, count);
            left -= count;
        } else {
            // The run's groups are whole bytes at the cursor, possibly spread
            // over buffers; the stream's last group may pad past the rows.
            let mut bytes_left = header >> 1;
            while bytes_left > 0 && left > 0 {
                let buffer = &data[position.buffer_index];
                if position.offset == buffer.len() {
                    position.buffer_index += 1;
                    position.offset = 0;
                    continue;
                }
                let take = bytes_left.min(buffer.len() - position.offset);
                let count = (take * 8).min(left);
                bits.push_bytes(&buffer[position.offset..position.offset + take], count);
                left -= count;
                bytes_left -= take;
                position.offset += take;
            }
        }
    }
    let present = bits.finish();
    presence.len = num_values;
    (present < num_values).then_some(presence)
}

/// How many bytes of `data` lie between the two positions.
fn bytes_between(data: &[Bytes], from: ReaderPosition, to: ReaderPosition) -> usize {
    let whole: usize = data[from.buffer_index..to.buffer_index]
        .iter()
        .map(|buffer| buffer.len())
        .sum();
    whole + to.offset - from.offset
}

/// Reads the run header at `position`: the header word and, for a repeated
/// run, its one-byte value. A header is at most a five-byte varint and that
/// byte; one the buffer holds whole is decoded in place, one at a buffer's
/// end through the reader, which crosses into the next buffer.
fn read_run_header(data: &[Bytes], position: &mut ReaderPosition) -> (usize, bool) {
    let buffer = &data[position.buffer_index];
    let bytes = &buffer[position.offset..];
    if bytes.len() >= 6 {
        let (header, used) = decode_varint(bytes);
        if header & 1 == 0 {
            position.offset += used + 1;
            (header, bytes[used] & 1 == 1)
        } else {
            position.offset += used;
            (header, false)
        }
    } else {
        let mut reader = MultiBufferReader::new(data, position);
        let header = reader.read_varint() as usize;
        let value = header & 1 == 0 && reader.read_u8() & 1 == 1;
        (header, value)
    }
}

/// Bits appended to a byte buffer through a word: the word is written whole
/// each time it fills, and the count of set bits is kept as it goes.
struct WordBits<'a> {
    bytes: &'a mut [u8],
    /// Bits written to `bytes`, a multiple of 64 until `finish`.
    written: usize,
    word: u64,
    /// Bits in `word`, below 64.
    filled: u32,
    present: usize,
}

impl<'a> WordBits<'a> {
    fn over(bytes: &'a mut [u8]) -> Self {
        Self {
            bytes,
            written: 0,
            word: 0,
            filled: 0,
            present: 0,
        }
    }

    /// Appends the low `count` bits of `bits`, `count` at most 64 and the
    /// higher bits zero.
    #[inline(always)]
    fn push(&mut self, bits: u64, count: u32) {
        let room = 64 - self.filled;
        if count < room {
            self.word |= bits << self.filled;
            self.filled += count;
            return;
        }
        self.word |= bits << self.filled;
        self.flush();
        // The bits that did not fit start the next word.
        self.word = if room == 64 { 0 } else { bits >> room };
        self.filled = count - room;
    }

    fn flush(&mut self) {
        let at = self.written / 8;
        self.bytes[at..at + 8].copy_from_slice(&self.word.to_le_bytes());
        self.present += self.word.count_ones() as usize;
        self.written += 64;
        self.word = 0;
        self.filled = 0;
    }

    /// Appends `count` bits of `value`.
    fn push_run(&mut self, value: bool, mut count: usize) {
        let pattern = if value { u64::MAX } else { 0 };
        while count > 0 {
            if self.filled == 0 && count >= 64 {
                // Whole words straight to the buffer, which is zero already.
                let words = count / 64;
                let at = self.written / 8;
                if value {
                    self.bytes[at..at + words * 8].fill(0xff);
                    self.present += words * 64;
                }
                self.written += words * 64;
                count -= words * 64;
                continue;
            }
            let take = count.min(64) as u32;
            let bits = if take == 64 {
                pattern
            } else {
                pattern & ((1u64 << take) - 1)
            };
            self.push(bits, take);
            count -= take as usize;
        }
    }

    /// Appends the first `count` bits of `chunk`, which holds them packed
    /// least significant bit first.
    fn push_bytes(&mut self, chunk: &[u8], mut count: usize) {
        let mut at = 0;
        while count >= 64 {
            let word = u64::from_le_bytes(chunk[at..at + 8].try_into().unwrap());
            self.push(word, 64);
            at += 8;
            count -= 64;
        }
        if count > 0 {
            let mut tail = [0u8; 8];
            let used = count.div_ceil(8);
            tail[..used].copy_from_slice(&chunk[at..at + used]);
            let word = u64::from_le_bytes(tail) & ((1u64 << count) - 1);
            self.push(word, count as u32);
        }
    }

    /// Writes the bits still in the word and returns the count of set bits.
    fn finish(mut self) -> usize {
        if self.filled > 0 {
            let at = self.written / 8;
            let used = (self.filled as usize).div_ceil(8);
            self.bytes[at..at + used].copy_from_slice(&self.word.to_le_bytes()[..used]);
            self.present += self.word.count_ones() as usize;
        }
        self.present
    }
}

/// Decode the two length-prefixed level streams at the beginning of a
/// repeated page once. Their end is the start of the encoded scalar values.
pub(crate) fn decode_list_levels(
    page: &DataPage,
    max_rep: i16,
    max_def: i16,
) -> Result<ListLevels> {
    let header = &page.header;
    if header.definition_level_encoding != Encoding::RLE
        || header.repetition_level_encoding != Encoding::RLE
    {
        return Err(Error::InvalidLevels("LIST requires RLE level encoding"));
    }
    if header.num_values <= 0 {
        return Err(Error::InvalidList("empty data page"));
    }
    let entries = header.num_values as usize;
    let mut position = ReaderPosition::default();
    let mut reader = MultiBufferReader::new(&page.data, &mut position);
    let total: usize = page.data.iter().map(Bytes::len).sum();
    let mut levels = |max| -> Result<Vec<u8>> {
        let available = total - reader.consumed();
        let bytes = level_stream_length(&mut reader, available)?;
        let mut values = Vec::with_capacity(entries);
        decode_nested_levels(&mut reader, entries, bytes, max, |value, count| {
            values.resize(values.len() + count, value as u8);
        })?;
        Ok(values)
    };
    Ok(ListLevels {
        repetition: levels(max_rep)?,
        definition: levels(max_def)?,
        values_start: position,
    })
}

/// Decode an RLE/bit-packed hybrid stream, emitting (level, run length).
/// Writers may pad the final run to a whole block. The page header
/// determines the number of entries and the byte length locates the values.
fn decode_nested_levels(
    reader: &mut MultiBufferReader,
    num_values: usize,
    byte_len: usize,
    max_level: i16,
    mut emit: impl FnMut(u32, usize),
) -> Result<()> {
    let width = bit_width_for(max_level);
    let mut bytes_left = byte_len;
    let mut left = num_values;
    let mut next_byte = |bytes_left: &mut usize| {
        *bytes_left = bytes_left
            .checked_sub(1)
            .ok_or(Error::InvalidLevels("truncated run"))?;
        Ok::<_, Error>(reader.read_u8())
    };
    while left > 0 {
        let mut header = 0_u32;
        for shift in (0..=28).step_by(7) {
            let byte = next_byte(&mut bytes_left)?;
            if shift == 28 && byte > 15 {
                return Err(Error::InvalidLevels("run header overflow"));
            }
            header |= u32::from(byte & 127) << shift;
            if byte < 128 {
                break;
            }
        }
        let count = (header >> 1) as usize;
        if count == 0 {
            return Err(Error::InvalidLevels("zero-length run"));
        }
        if header & 1 == 0 {
            let mut value = 0;
            for byte in 0..width.div_ceil(8) {
                value |= u32::from(next_byte(&mut bytes_left)?) << (byte * 8);
            }
            if value > max_level as u32 {
                return Err(Error::InvalidLevels("level exceeds schema maximum"));
            }
            let count = count.min(left);
            emit(value, count);
            left -= count;
        } else {
            // A group of eight levels takes exactly `width` bytes. DuckDB
            // writes full 256-entry blocks even at the end of a short page.
            if count > bytes_left / width as usize {
                return Err(Error::InvalidLevels("truncated packed levels"));
            }
            let (mut acc, mut acc_bits) = (0u32, 0u32);
            let entries = left.min(count * 8);
            for _ in 0..entries {
                while acc_bits < width {
                    acc |= u32::from(next_byte(&mut bytes_left)?) << acc_bits;
                    acc_bits += 8;
                }
                let value = acc & ((1u32 << width) - 1);
                acc >>= width;
                acc_bits -= width;
                if value > max_level as u32 {
                    return Err(Error::InvalidLevels("level exceeds schema maximum"));
                }
                emit(value, 1);
            }
            left -= entries;
        }
    }
    reader.skip(bytes_left);
    Ok(())
}

/// Bits needed to encode the levels `0..=max_def_level`.
fn bit_width_for(max_def_level: i16) -> u32 {
    (max_def_level as u32 + 1)
        .next_power_of_two()
        .trailing_zeros()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn varint(out: &mut Vec<u8>, mut v: u32) {
        loop {
            let byte = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                out.push(byte);
                return;
            }
            out.push(byte | 0x80);
        }
    }

    /// Encode `levels` as RLE runs (one value byte per run; bit_width <= 8).
    fn rle(levels: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut i = 0;
        while i < levels.len() {
            let run = levels[i..].iter().take_while(|&&x| x == levels[i]).count();
            varint(&mut out, (run as u32) << 1);
            out.push(levels[i]);
            i += run;
        }
        out
    }

    /// Encode `levels` as one bit-packed run of `bit_width`-bit values, LSB-first
    /// (Parquet's order), padding the final group of 8 with zeroes.
    fn bit_packed(levels: &[u8], bit_width: u32) -> Vec<u8> {
        let groups = levels.len().div_ceil(8);
        let mut padded = levels.to_vec();
        padded.resize(groups * 8, 0);
        let mut out = Vec::new();
        varint(&mut out, ((groups as u32) << 1) | 1);
        let (mut acc, mut bits) = (0u64, 0u32);
        for &l in &padded {
            acc |= (l as u64) << bits;
            bits += bit_width;
            while bits >= 8 {
                out.push((acc & 0xff) as u8);
                acc >>= 8;
                bits -= 8;
            }
        }
        out
    }

    /// Decodes a levels section made of `stream`, and checks the cursor lands
    /// on the bytes after it.
    fn decode(stream: &[u8], num_values: usize, max_def_level: i16) -> Option<Vec<bool>> {
        let mut page = (stream.len() as u32).to_le_bytes().to_vec();
        page.extend_from_slice(stream);
        page.extend_from_slice(b"values");
        let data = vec![Bytes::from(page)];
        let mut position = ReaderPosition::default();

        let presence = decode_def_levels(&data, &mut position, num_values, max_def_level).unwrap();

        assert_eq!(position.offset, 4 + stream.len());
        presence.map(|presence| {
            (0..num_values)
                .map(|row| presence.is_present(row))
                .collect()
        })
    }

    fn list_page(num_values: i32, data: Vec<Bytes>) -> DataPage {
        DataPage {
            header: crate::thrift::headers::DataPageHeader {
                num_values,
                encoding: Encoding::PLAIN,
                definition_level_encoding: Encoding::RLE,
                repetition_level_encoding: Encoding::RLE,
                statistics: None,
            },
            list_levels: None,
            data,
            filter_mask: None,
        }
    }

    #[test]
    fn list_levels_and_length_prefixes_can_cross_buffers() {
        let repetition = [0, 0, 0, 1, 2, 2, 1, 0, 1];
        let definition = [0, 1, 2, 5, 4, 5, 3, 5, 2];
        let mut data = Vec::new();
        for stream in [bit_packed(&repetition, 2), rle(&definition)] {
            data.extend((stream.len() as u32).to_le_bytes());
            data.extend(stream);
        }
        data.push(42);
        let page = list_page(9, data.chunks(1).map(Bytes::copy_from_slice).collect());

        let mut levels = decode_list_levels(&page, 2, 5).unwrap();

        assert_eq!(levels.repetition, repetition);
        assert_eq!(levels.definition, definition);
        let mut reader = MultiBufferReader::new(&page.data, &mut levels.values_start);
        assert_eq!(reader.read_u8(), 42);
    }

    #[test]
    fn list_level_streams_can_end_in_padded_256_entry_blocks() {
        let mut data = Vec::new();
        for (levels, width) in [([0, 1, 0], 1), ([3, 2, 1], 2)] {
            let mut padded = [0; 256];
            padded[..3].copy_from_slice(&levels);
            let stream = bit_packed(&padded, width);
            data.extend((stream.len() as u32).to_le_bytes());
            data.extend(stream);
        }
        data.push(42);
        let page = list_page(3, vec![Bytes::from(data)]);

        let mut levels = decode_list_levels(&page, 1, 3).unwrap();

        assert_eq!(levels.repetition, [0, 1, 0]);
        assert_eq!(levels.definition, [3, 2, 1]);
        assert_eq!(
            MultiBufferReader::new(&page.data, &mut levels.values_start).read_u8(),
            42
        );
    }

    #[test]
    fn invalid_list_levels_are_rejected() {
        for data in [
            vec![],
            vec![3, 0, 0, 0, 2, 0],                   // missing run bytes
            vec![1, 0, 0, 0, 128],                    // unterminated run header
            vec![2, 0, 0, 0, 0, 0],                   // zero-length run
            vec![2, 0, 0, 0, 2, 3],                   // repetition exceeds two
            vec![2, 0, 0, 0, 2, 0],                   // missing definition levels
            vec![2, 0, 0, 0, 2, 0, 2, 0, 0, 0, 2, 6], // definition exceeds five
        ] {
            let page = list_page(1, vec![Bytes::from(data)]);

            let result = decode_list_levels(&page, 2, 5);

            assert!(matches!(result, Err(Error::InvalidLevels(_))));
        }
    }

    #[test]
    fn all_present_is_none() {
        let bytes = rle(&[1, 1, 1]);

        assert_eq!(decode(&bytes, 3, 1), None);
    }

    #[test]
    fn rle_nulls_yield_a_mask() {
        let bytes = rle(&[1, 1, 0, 0, 1]);

        assert_eq!(
            decode(&bytes, 5, 1),
            Some(vec![true, true, false, false, true])
        );
    }

    #[test]
    fn two_level_present_only_at_max() {
        // max_def 2: present where def == 2; def == 1 is null at an ancestor.
        let bytes = rle(&[2, 1, 2, 0]);

        assert_eq!(decode(&bytes, 4, 2), Some(vec![true, false, true, false]));
    }

    #[test]
    fn two_level_all_present_is_none() {
        let bytes = rle(&[2, 2, 2]);

        assert_eq!(decode(&bytes, 3, 2), None);
    }

    #[test]
    fn three_level_bit_width_two() {
        // max_def 3 -> bit_width 2; present only where def == 3.
        let bytes = rle(&[3, 1, 3, 2, 0]);

        assert_eq!(
            decode(&bytes, 5, 3),
            Some(vec![true, false, true, false, false])
        );
    }

    #[test]
    fn bit_width_three_levels() {
        // max_def 7 -> bit_width 3.
        let bytes = rle(&[7, 0, 7, 4]);

        assert_eq!(decode(&bytes, 4, 7), Some(vec![true, false, true, false]));
    }

    #[test]
    fn bit_packed_one_level() {
        let bytes = bit_packed(&[1, 0, 1, 0, 0, 1], 1);

        assert_eq!(
            decode(&bytes, 6, 1),
            Some(vec![true, false, true, false, false, true])
        );
    }

    #[test]
    fn bit_packed_levels_cross_word_boundaries() {
        let levels: Vec<u8> = (0..150).map(|i| (i % 5 != 2) as u8).collect();
        let bytes = bit_packed(&levels, 1);

        let want: Vec<bool> = levels.iter().map(|&l| l == 1).collect();
        assert_eq!(decode(&bytes, 150, 1), Some(want));
    }

    #[test]
    fn runs_and_groups_mix_across_words() {
        // Ten present, a packed group with nulls, a run of 70 nulls, three
        // present: runs that start and end inside words and a group between.
        let mut stream = rle(&[1; 10]);
        stream.extend(bit_packed(&[1, 0, 1, 1, 0, 0, 1, 0], 1));
        stream.extend(rle(&[0; 70]));
        stream.extend(rle(&[1; 3]));

        let mut want = vec![true; 10];
        want.extend([true, false, true, true, false, false, true, false]);
        want.extend([false; 70]);
        want.extend([true; 3]);
        assert_eq!(decode(&stream, 91, 1), Some(want));
    }

    #[test]
    fn bit_packed_two_level() {
        let bytes = bit_packed(&[2, 0, 2, 1], 2);

        assert_eq!(decode(&bytes, 4, 2), Some(vec![true, false, true, false]));
    }

    #[test]
    fn decodes_exactly_num_values_when_run_is_longer() {
        let bytes = rle(&[0, 0, 0, 0, 0]); // a run of 5

        assert_eq!(decode(&bytes, 3, 1), Some(vec![false, false, false]));
    }

    #[test]
    fn a_null_after_present_rows_keeps_them_present() {
        let bytes = rle(&[1, 1, 1, 0]);

        assert_eq!(decode(&bytes, 4, 1), Some(vec![true, true, true, false]));
    }

    #[test]
    fn a_present_run_longer_than_the_page_is_none() {
        let bytes = rle(&[1; 10]);

        assert_eq!(decode(&bytes, 3, 1), None);
    }

    #[test]
    fn all_present_in_bit_packed_groups_is_none() {
        let bytes = bit_packed(&[1; 20], 1);

        assert_eq!(decode(&bytes, 20, 1), None);
    }

    /// Decodes a levels section whose page is split into buffers at the given
    /// page offsets.
    fn decode_split(stream: &[u8], num_values: usize, cuts: &[usize]) -> Option<Vec<bool>> {
        let mut page = (stream.len() as u32).to_le_bytes().to_vec();
        page.extend_from_slice(stream);
        page.extend_from_slice(b"values");
        let mut data = Vec::new();
        let mut start = 0;
        for &cut in cuts.iter().chain([&page.len()]) {
            data.push(Bytes::copy_from_slice(&page[start..cut]));
            start = cut;
        }
        let mut position = ReaderPosition::default();

        let presence = decode_def_levels(&data, &mut position, num_values, 1).unwrap();

        assert_eq!(
            bytes_between(&data, ReaderPosition::default(), position),
            4 + stream.len()
        );
        presence.map(|presence| {
            (0..num_values)
                .map(|row| presence.is_present(row))
                .collect()
        })
    }

    #[test]
    fn levels_split_across_buffers() {
        // Ten present, a packed group with nulls, a run of 70 nulls, three
        // present; the buffers cut the length prefix, the first run's value
        // byte, the packed group and the last run's header.
        let mut stream = rle(&[1; 10]);
        stream.extend(bit_packed(&[1, 0, 1, 1, 0, 0, 1, 0], 1));
        stream.extend(rle(&[0; 70]));
        stream.extend(rle(&[1; 3]));
        let last_header = 4 + stream.len() - 2;

        let mut want = vec![true; 10];
        want.extend([true, false, true, true, false, false, true, false]);
        want.extend([false; 70]);
        want.extend([true; 3]);
        assert_eq!(
            decode_split(&stream, 91, &[2, 5, 7, last_header]),
            Some(want.clone())
        );
        assert_eq!(decode_split(&stream, 91, &[4, 6, 8]), Some(want));
    }

    #[test]
    fn a_stream_short_of_the_rows_is_rejected() {
        let data = [Bytes::from_static(&[2, 0, 0, 0, 4, 1, 16, 1])];

        let result = decode_def_levels(&data, &mut ReaderPosition::default(), 10, 1);

        assert!(matches!(result, Err(Error::InvalidLevels(_))));
    }

    #[test]
    fn counts_the_present_rows_of_any_range() {
        // 70 present rows, 3 nulls, 20 present rows.
        let mut levels = vec![1u8; 70];
        levels.extend([0, 0, 0]);
        levels.extend([1; 20]);
        let mut page = (rle(&levels).len() as u32).to_le_bytes().to_vec();
        page.extend(rle(&levels));
        let data = vec![Bytes::from(page)];
        let mut position = ReaderPosition::default();

        let presence = decode_def_levels(&data, &mut position, 93, 1)
            .unwrap()
            .unwrap();

        assert_eq!(presence.count_present_in(0, 93), 90);
        assert_eq!(presence.count_present_in(68, 7), 4);
        assert_eq!(presence.count_present_in(70, 3), 0);
        assert_eq!(presence.count_present_in(5, 10), 10);
    }
}
