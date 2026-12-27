//! Reads the RLE/bit-packed hybrid a dictionary-encoded data page stores its
//! indices in, a batch at a time.

use super::bits::{Unpacked, prefetch_range, read_uvarint, unpack};
use bytes::Bytes;

enum Run {
    /// `left` more copies of `value`.
    Repeated { left: usize, value: u64 },
    /// `left` more packed values, the next one at bit `bit` of the page.
    Packed { left: usize, bit: usize },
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
