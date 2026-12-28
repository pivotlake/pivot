//! Reads the RLE/bit-packed hybrid a dictionary-encoded data page stores its
//! indices in, a batch at a time.

use super::bits::{Unpacked, prefetch_range, read_uvarint, unpack};
use super::index_set::{IndexFlags, RowMarks};
use bytes::Bytes;

enum Run {
    /// `left` more copies of `value`.
    Repeated { left: usize, value: u64 },
    /// `left` more packed values, the next one at bit `bit` of the page.
    Packed { left: usize, bit: usize },
}

/// Where one run of a column chunk's indices lies, for reading any one of
/// them.
pub struct PlacedRun {
    pub first_row: usize,
    /// The row after the run's last.
    pub end_row: usize,
    pub values: PlacedValues,
}

pub enum PlacedValues {
    /// Every index of the run.
    Repeated(u32),
    /// The indices packed `width` bits each from bit `first_bit` of the
    /// body of data page `page`.
    Packed {
        page: usize,
        first_bit: usize,
        width: u32,
    },
}

/// The indices of one dictionary-encoded data page.
pub struct HybridDecoder {
    bytes: Bytes,
    /// Where the next run header starts.
    position: usize,
    width: u32,
    run: Run,
}

impl HybridDecoder {
    /// A decoder over the body of a dictionary-encoded data page with no
    /// levels: the index width in its first byte, then the runs.
    pub fn new(page_body: Bytes) -> Self {
        Self {
            position: 1,
            width: u32::from(page_body[0]),
            bytes: page_body,
            run: Run::Repeated { left: 0, value: 0 },
        }
    }

    fn start_next_run(&mut self) {
        let header = read_uvarint(&self.bytes, &mut self.position);
        if header & 1 == 1 {
            let values = (header >> 1) as usize * 8;
            self.run = Run::Packed {
                left: values,
                bit: self.position * 8,
            };
            self.position += (values * self.width as usize).div_ceil(8);
        } else {
            let value_bytes = (self.width as usize).div_ceil(8);
            let mut value = 0u64;
            for (index, byte) in self.bytes[self.position..self.position + value_bytes]
                .iter()
                .enumerate()
            {
                value |= u64::from(*byte) << (8 * index);
            }
            self.position += value_bytes;
            // A repeated value is stored in whole bytes; keep only the index.
            value &= (1u64 << self.width) - 1;
            self.run = Run::Repeated {
                left: (header >> 1) as usize,
                value,
            };
        }
    }

    /// Appends to `runs` where each run of the page's `value_count` indices
    /// lies, up to the run row `last_row` lies in. The page is data page
    /// `page` of its chunk and starts at row `first_row`. Fails for a page
    /// whose runs end before its indices do.
    pub fn place_runs(
        page_body: Bytes,
        page: usize,
        first_row: usize,
        value_count: usize,
        last_row: usize,
        runs: &mut Vec<PlacedRun>,
    ) -> Result<(), String> {
        let mut decoder = Self::new(page_body);
        let end_row = first_row + value_count;
        let mut row = first_row;
        while row < end_row && row <= last_row {
            if decoder.position >= decoder.bytes.len() {
                return Err("a page's runs end before its indices do".into());
            }
            decoder.start_next_run();
            let (length, values) = match decoder.run {
                Run::Repeated { left, value } => (left, PlacedValues::Repeated(value as u32)),
                Run::Packed { left, bit } => (
                    left,
                    PlacedValues::Packed {
                        page,
                        first_bit: bit,
                        width: decoder.width,
                    },
                ),
            };
            // The last packed run is padded to a whole group of eight.
            let run_end = (row + length).min(end_row);
            if run_end > row {
                runs.push(PlacedRun {
                    first_row: row,
                    end_row: run_end,
                    values,
                });
            }
            row = run_end;
        }
        Ok(())
    }

    /// Decodes the next `out.len()` indices. The page must hold them.
    #[inline]
    pub fn read<T: Unpacked>(&mut self, out: &mut [T]) {
        let mut filled = 0;
        while filled < out.len() {
            let wanted = out.len() - filled;
            match &mut self.run {
                Run::Repeated { left: 0, .. } | Run::Packed { left: 0, .. } => {
                    self.start_next_run();
                }
                Run::Repeated { left, value } => {
                    let count = wanted.min(*left);
                    out[filled..filled + count].fill(T::from_word(*value));
                    *left -= count;
                    filled += count;
                }
                Run::Packed { left, bit } => {
                    let count = wanted.min(*left);
                    unpack(
                        &self.bytes,
                        *bit,
                        self.width,
                        &mut out[filled..filled + count],
                    );
                    *left -= count;
                    *bit += count * self.width as usize;
                    filled += count;
                }
            }
        }
    }

    /// Marks the rows of those of the next `count` indices that are in
    /// `flags`, the first of them being of row `first_row`. Returns whether
    /// every index is of the flags' dictionary. The page must hold the
    /// indices.
    pub fn mark_members(
        &mut self,
        flags: &IndexFlags,
        count: usize,
        first_row: usize,
        marks: &mut RowMarks,
    ) -> bool {
        let mut are_all_known = true;
        let mut tested = 0;
        while tested < count {
            let row = first_row + tested;
            let (run_len, is_known) = match &mut self.run {
                Run::Repeated { left: 0, .. } | Run::Packed { left: 0, .. } => {
                    self.start_next_run();
                    continue;
                }
                Run::Repeated { left, value } => {
                    let run_len = (count - tested).min(*left);
                    let is_known = flags.mark_repeated_members(*value as u32, run_len, row, marks);
                    *left -= run_len;
                    (run_len, is_known)
                }
                Run::Packed { left, bit } => {
                    let run_len = (count - tested).min(*left);
                    let is_known = flags.mark_packed_members(
                        &self.bytes,
                        *bit,
                        self.width,
                        run_len,
                        row,
                        marks,
                    );
                    *left -= run_len;
                    *bit += run_len * self.width as usize;
                    (run_len, is_known)
                }
            };
            are_all_known &= is_known;
            tested += run_len;
        }
        are_all_known
    }

    /// Prefetches the bytes the next `count` indices are packed in.
    #[inline]
    pub fn prefetch_next(&self, count: usize) {
        let start = match &self.run {
            Run::Packed { left, bit } if *left > 0 => bit / 8,
            _ => self.position,
        };
        prefetch_range(&self.bytes, start, (count * self.width as usize) / 8 + 8);
    }

    /// Advances past the next `count` indices.
    pub fn skip(&mut self, mut count: usize) {
        while count > 0 {
            match &mut self.run {
                Run::Repeated { left: 0, .. } | Run::Packed { left: 0, .. } => {
                    self.start_next_run();
                }
                Run::Repeated { left, .. } => {
                    let skipped = count.min(*left);
                    *left -= skipped;
                    count -= skipped;
                }
                Run::Packed { left, bit } => {
                    let skipped = count.min(*left);
                    *left -= skipped;
                    *bit += skipped * self.width as usize;
                    count -= skipped;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repeated_run_and_a_packed_run_decode_across_batches() {
        // Width 3: five copies of 6, then eight packed values 0..8.
        let page = [
            3u8,
            5 << 1,
            6,
            (1 << 1) | 1,
            0b1000_1000,
            0b1100_0110,
            0b1111_1010,
        ];
        let mut decoder = HybridDecoder::new(Bytes::copy_from_slice(&page));
        let mut first = [0u8; 7];
        let mut second = [0u8; 6];

        decoder.read(&mut first);
        decoder.read(&mut second);

        assert_eq!(first, [6, 6, 6, 6, 6, 0, 1]);
        assert_eq!(second, [2, 3, 4, 5, 6, 7]);
    }

    #[test]
    fn skipped_indices_are_not_returned() {
        let page = [
            3u8,
            5 << 1,
            6,
            (1 << 1) | 1,
            0b1000_1000,
            0b1100_0110,
            0b1111_1010,
        ];
        let mut decoder = HybridDecoder::new(Bytes::copy_from_slice(&page));
        let mut rest = [0u8; 3];

        decoder.skip(10);
        decoder.read(&mut rest);

        assert_eq!(rest, [5, 6, 7]);
    }
}
