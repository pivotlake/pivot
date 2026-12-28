//! A cursor over a `DELTA_BINARY_PACKED` column chunk whose values ascend,
//! as the keys of a table stored in key order do.
//!
//! The values are walked a miniblock at a time. Ascending values that lie
//! close together have small differences, so a miniblock's values are
//! handled as 16-bit distances from the value before it. Walking sums the
//! differences sixteen at a time and keeps the distance after each sixteen;
//! the distances inside a sixteen are worked out only for the sixteen a
//! value is looked for in.

use bytes::Bytes;

use super::Error;
#[cfg(target_arch = "aarch64")]
use super::bits::SixteenUnpacker;
use super::bits::{
    MAX_WORD_WIDTH, count_running_sums, mark_nonzero, read_bits, read_uvarint, read_zigzag_varint,
    sum_running_sixteen, sum_sixteens,
};
use super::scan::ColumnChunkPages;
use crate::thrift::general::Encoding;

/// The most miniblocks a block is cut into.
const MAX_MINIBLOCKS: usize = 64;

/// The most values a miniblock holds for a [`KeyDirectory`] to add them up
/// by sixteens.
const MAX_SUMMED_LEN: usize = 1024;

pub struct AscendingKeys {
    pages: std::vec::IntoIter<(Bytes, usize)>,
    /// What every key is counted from: keys are handled as their distance
    /// from it, in 32 bits.
    origin: u32,
    bytes: Bytes,
    /// Where the next miniblock, or the block header before it, starts.
    position: usize,
    values_per_miniblock: usize,
    miniblocks_per_block: usize,
    left_in_page: usize,
    min_delta: i64,
    widths: [u8; MAX_MINIBLOCKS],
    /// The next miniblock's place in its block; past the last one when a
    /// block header comes first.
    next_miniblock: usize,
    /// The row of the current miniblock's first value, and how many values
    /// it holds.
    first_row: usize,
    len: usize,
    /// The key before the current miniblock's first, or that first key
    /// itself at the start of a page.
    base: u32,
    /// The current miniblock's last key.
    last: u32,
    /// Whether the current miniblock's distances fit 16 bits and are kept
    /// by sixteens, not in `wide`.
    is_narrow: bool,
    /// Where the current miniblock's differences are packed and how wide,
    /// and what each of a narrow miniblock's is raised by.
    packed_bit: usize,
    width: u32,
    raise: u16,
    /// The distance from the base of the last of every sixteen values, and
    /// of the last value; padded with `u16::MAX` to a multiple of eight.
    samples: Vec<u16>,
    /// The sixteen whose values' distances are in `expanded`, where places
    /// past the miniblock's last value hold `u16::MAX`.
    expanded_sixteen: usize,
    expanded: [u16; 16],
    /// Each value's distance from the base, when not narrow.
    wide: Vec<u32>,
    is_done: bool,
}

impl AscendingKeys {
    /// A cursor before the first key of `chunk`. `origin` is a value no key
    /// of the chunk is below, and less than 2^31 below the largest. Fails
    /// for a chunk with a page in another encoding.
    pub fn new(chunk: &ColumnChunkPages, origin: i64) -> Result<Self, Error> {
        let mut pages = Vec::with_capacity(chunk.pages.len());
        for page in &chunk.pages {
            if page.header.encoding != Encoding::DELTA_BINARY_PACKED {
                return Err(Error::Unsupported(format!(
                    "expected delta-packed pages, found {}",
                    page.header.encoding
                )));
            }
            pages.push((
                chunk.slice_page_values(page),
                page.header.num_values as usize,
            ));
        }
        Ok(Self::from_pages(pages, origin))
    }

    /// The pages of `chunk` as [`from_pages`](Self::from_pages) takes them,
    /// copied, so that they can be kept once the scan that handed the chunk
    /// out has moved on. Fails for a chunk with a page in another encoding.
    pub fn copy_pages(chunk: &ColumnChunkPages) -> Result<Vec<(Bytes, usize)>, Error> {
        let pages = Self::new(chunk, 0)?.pages;
        Ok(pages
            .map(|(bytes, value_count)| (Bytes::copy_from_slice(&bytes), value_count))
            .collect())
    }

    /// A cursor before the first key of `pages`, each the encoded values of
    /// a delta-packed page with their count. `origin` is as for
    /// [`new`](Self::new).
    pub fn from_pages(pages: Vec<(Bytes, usize)>, origin: i64) -> Self {
        Self {
            pages: pages.into_iter(),
            origin: origin as u32,
            bytes: Bytes::new(),
            position: 0,
            values_per_miniblock: 0,
            miniblocks_per_block: 0,
            left_in_page: 0,
            min_delta: 0,
            widths: [0; MAX_MINIBLOCKS],
            next_miniblock: 0,
            first_row: 0,
            len: 0,
            base: 0,
            last: 0,
            is_narrow: true,
            packed_bit: 0,
            width: 0,
            raise: 0,
            samples: Vec::new(),
            expanded_sixteen: 0,
            expanded: [u16::MAX; 16],
            wide: Vec::new(),
            is_done: false,
        }
    }

    fn fail_descending() -> Error {
        Error::Unsupported("the keys of a row group do not ascend".into())
    }

    fn fail_wide() -> Error {
        Error::Unsupported("the keys of a row group span more than 31 bits".into())
    }

    /// Makes the next miniblock the current one. `false` once the chunk has
    /// no more.
    fn advance(&mut self) -> Result<bool, Error> {
        self.advance_summing(true)
    }

    /// [`advance`](Self::advance) that, when `wants_sums` is not set, leaves
    /// out the distances of a narrow miniblock's values and with them the
    /// miniblock's last key: only where its differences are packed is known.
    fn advance_summing(&mut self, wants_sums: bool) -> Result<bool, Error> {
        self.first_row += self.len;
        while self.left_in_page == 0 {
            let Some((bytes, _)) = self.pages.next() else {
                self.len = 0;
                self.is_done = true;
                return Ok(false);
            };
            // A page starts with its first value, which stands as a
            // miniblock of its own.
            let mut position = 0;
            let values_per_block = read_uvarint(&bytes, &mut position) as usize;
            let miniblocks_per_block = read_uvarint(&bytes, &mut position) as usize;
            let value_count = read_uvarint(&bytes, &mut position) as usize;
            let first = read_zigzag_varint(&bytes, &mut position);
            if !(1..=MAX_MINIBLOCKS).contains(&miniblocks_per_block)
                || values_per_block < miniblocks_per_block
            {
                return Err(Error::Unsupported(
                    "a delta-packed page with an unexpected block layout".into(),
                ));
            }
            self.bytes = bytes;
            self.position = position;
            self.values_per_miniblock = values_per_block / miniblocks_per_block;
            self.miniblocks_per_block = miniblocks_per_block;
            self.next_miniblock = miniblocks_per_block;
            let sixteens = self.values_per_miniblock.div_ceil(16);
            self.samples.resize(sixteens.div_ceil(8) * 8, u16::MAX);
            self.wide.resize(self.values_per_miniblock, 0);
            if value_count == 0 {
                continue;
            }
            let first = (first as u32).wrapping_sub(self.origin);
            if first >= 1 << 31 {
                return Err(Self::fail_wide());
            }
            if self.first_row > 0 && first < self.last {
                return Err(Self::fail_descending());
            }
            self.left_in_page = value_count - 1;
            self.len = 1;
            self.base = first;
            self.last = first;
            self.is_narrow = true;
            self.samples.fill(u16::MAX);
            self.samples[0] = 0;
            self.expanded = [u16::MAX; 16];
            self.expanded[0] = 0;
            self.expanded_sixteen = 0;
            return Ok(true);
        }

        if self.next_miniblock >= self.miniblocks_per_block {
            self.min_delta = read_zigzag_varint(&self.bytes, &mut self.position);
            self.widths[..self.miniblocks_per_block].copy_from_slice(
                &self.bytes[self.position..self.position + self.miniblocks_per_block],
            );
            self.position += self.miniblocks_per_block;
            self.next_miniblock = 0;
        }
        let width = u32::from(self.widths[self.next_miniblock]);
        self.next_miniblock += 1;
        let len = self.left_in_page.min(self.values_per_miniblock);
        let first_bit = self.position * 8;
        self.position += (self.values_per_miniblock * width as usize).div_ceil(8);
        self.left_in_page -= len;
        self.len = len;
        self.base = self.last;

        let largest_delta = self.min_delta.saturating_add((1i64 << width.min(62)) - 1);
        self.is_narrow = width <= 8
            && self.min_delta >= 0
            && largest_delta <= 255
            && largest_delta * self.values_per_miniblock as i64 <= i64::from(u16::MAX);
        self.packed_bit = first_bit;
        self.width = width;
        let sum = if self.is_narrow {
            self.raise = self.min_delta as u16;
            self.expanded_sixteen = usize::MAX;
            if !wants_sums {
                return Ok(true);
            }
            let sixteens = len.div_ceil(16);
            let sum = sum_sixteens(
                &self.bytes,
                first_bit,
                width,
                self.raise,
                len,
                &mut self.samples[..sixteens],
            );
            self.samples[sixteens..].fill(u16::MAX);
            u32::from(sum)
        } else {
            let mut sum = 0u32;
            for (index, distance) in self.wide[..len].iter_mut().enumerate() {
                let bit = first_bit + index * width as usize;
                let packed = if width == 0 {
                    0
                } else if width <= MAX_WORD_WIDTH {
                    read_bits(&self.bytes, bit, width)
                } else {
                    return Err(Self::fail_wide());
                };
                let delta = self.min_delta.wrapping_add(packed as i64);
                if delta < 0 {
                    return Err(Self::fail_descending());
                }
                sum = u32::try_from(delta)
                    .ok()
                    .and_then(|delta| sum.checked_add(delta))
                    .ok_or_else(Self::fail_wide)?;
                *distance = sum;
            }
            sum
        };
        self.last = self
            .base
            .checked_add(sum)
            .filter(|last| *last < 1 << 31)
            .ok_or_else(Self::fail_wide)?;
        Ok(true)
    }

    /// How many of `values`, a multiple of eight of them, are below `bound`.
    #[inline(always)]
    fn count_values_below(values: &[u16], bound: u16) -> usize {
        debug_assert!(values.len() % 8 == 0);
        #[cfg(target_arch = "aarch64")]
        {
            use std::arch::aarch64::*;
            // SAFETY: `values` holds a multiple of eight values, read eight
            // at a time.
            unsafe {
                let bound = vdupq_n_u16(bound);
                let mut below = vdupq_n_u16(0);
                for start in (0..values.len()).step_by(8) {
                    let eight = vld1q_u16(values.as_ptr().add(start));
                    below = vsubq_u16(below, vcltq_u16(eight, bound));
                }
                usize::from(vaddvq_u16(below))
            }
        }
        #[cfg(not(target_arch = "aarch64"))]
        {
            values.iter().filter(|value| **value < bound).count()
        }
    }

    /// Works out the distances of the values of sixteen `sixteen` of the
    /// current miniblock, which is narrow.
    #[inline(always)]
    fn expand(&mut self, sixteen: usize) {
        if self.expanded_sixteen == sixteen {
            return;
        }
        let carry = match sixteen.checked_sub(1) {
            Some(before) => self.samples[before],
            None => 0,
        };
        sum_running_sixteen(
            &self.bytes,
            self.packed_bit + sixteen * 16 * self.width as usize,
            self.width,
            self.raise,
            carry,
            (self.len - sixteen * 16).min(16),
            &mut self.expanded,
        );
        self.expanded_sixteen = sixteen;
    }

    /// How many of the current miniblock's values are less than `distance`
    /// above its base.
    #[inline(always)]
    fn count_below(&mut self, distance: u32) -> usize {
        if !self.is_narrow {
            return self.wide[..self.len].partition_point(|value| *value < distance);
        }
        let Ok(distance) = u16::try_from(distance) else {
            return self.len;
        };
        // The values ascend, so those below are the sixteens that end below,
        // then the start of the next sixteen.
        let sixteens = Self::count_values_below(&self.samples, distance);
        if sixteens * 16 >= self.len {
            return self.len;
        }
        self.expand(sixteens);
        (sixteens * 16 + Self::count_values_below(&self.expanded, distance)).min(self.len)
    }

    /// How many of the current miniblock's values from the one at `index`
    /// on are `distance` above its base, when none from there on is less.
    #[inline(always)]
    fn count_equal_from(&mut self, mut index: usize, distance: u32) -> usize {
        let first = index;
        if !self.is_narrow {
            while index < self.len && self.wide[index] == distance {
                index += 1;
            }
            return index - first;
        }
        let Ok(distance) = u16::try_from(distance) else {
            return 0;
        };
        while index < self.len {
            self.expand(index / 16);
            let sixteen_end = (index / 16 * 16 + 16).min(self.len);
            // Places past the last value hold the largest distance there is,
            // so they are counted out again by the sixteen's end.
            let not_above = match distance.checked_add(1) {
                Some(above) => Self::count_values_below(&self.expanded, above),
                None => 16,
            };
            let equal_end = (index / 16 * 16 + not_above).min(sixteen_end);
            if equal_end < sixteen_end {
                return equal_end.max(index) - first;
            }
            index = sixteen_end;
        }
        index - first
    }

    /// The distance from the base of the current miniblock's value at
    /// `index`.
    #[inline(always)]
    fn read_distance(&mut self, index: usize) -> u32 {
        if self.is_narrow {
            self.expand(index / 16);
            u32::from(self.expanded[index % 16])
        } else {
            self.wide[index]
        }
    }

    /// Where in the current miniblock, which is narrow, the values
    /// `distance` above its base lie: how many values are below them, and
    /// how many they are. `None` when they may go on past the two sixteens
    /// looked at, or past the miniblock. `distance` is below `u16::MAX` and
    /// not above the miniblock's last value.
    #[inline(always)]
    fn find_in_two_sixteens(&self, distance: u16) -> Option<(usize, usize)> {
        // The values ascend, so those below are the sixteens that end below,
        // then the start of the next sixteen.
        let sixteens = Self::count_values_below(&self.samples, distance);
        let first = sixteens * 16;
        let carry = match sixteens.checked_sub(1) {
            Some(before) => self.samples[before],
            None => 0,
        };
        let width = self.width as usize;
        if first + 32 <= self.len {
            let (below, not_above) = count_running_sums(
                &self.bytes,
                self.packed_bit + first * width,
                self.width,
                self.raise,
                carry,
                distance,
            );
            return (not_above < 32).then_some((first + below, not_above - below));
        }
        let mut low = [u16::MAX; 16];
        let mut high = [u16::MAX; 16];
        sum_running_sixteen(
            &self.bytes,
            self.packed_bit + first * width,
            self.width,
            self.raise,
            carry,
            (self.len - first).min(16),
            &mut low,
        );
        if first + 16 < self.len {
            sum_running_sixteen(
                &self.bytes,
                self.packed_bit + (first + 16) * width,
                self.width,
                self.raise,
                self.samples[sixteens],
                (self.len - first - 16).min(16),
                &mut high,
            );
        }
        // Places past the last value hold the largest distance there is,
        // which is counted neither below nor equal.
        let below = Self::count_values_below(&low, distance);
        let not_above = Self::count_values_below(&low, distance + 1)
            + Self::count_values_below(&high, distance + 1);
        (first + not_above < self.len).then_some((first + below, not_above - below))
    }

    /// Moves to the first row whose key is at least `key`, given as its
    /// distance from the origin, and returns that row and how many rows hold
    /// exactly `key`. Keys must be asked for in ascending order. Past the
    /// last key, the row is the chunk's row count.
    #[inline]
    pub fn seek(&mut self, key: u32) -> Result<(usize, usize), Error> {
        while self.is_done || key > self.last || self.len == 0 {
            if self.is_done || !self.advance()? {
                return Ok((self.first_row, 0));
            }
        }
        // Most keys' rows end inside the miniblock they start in, and are
        // found without the cursor keeping anything of them.
        if self.is_narrow
            && key >= self.base
            && let Ok(distance) = u16::try_from(key - self.base)
            && distance < u16::MAX
            && let Some((index, equal)) = self.find_in_two_sixteens(distance)
        {
            return Ok((self.first_row + index, equal));
        }
        let mut distance = key.saturating_sub(self.base);
        let mut index = self.count_below(distance);
        let first_row = self.first_row + index;
        if key < self.base {
            return Ok((first_row, 0));
        }
        let mut lines = 0;
        loop {
            let equal = self.count_equal_from(index, distance);
            lines += equal;
            // Rows with this key may go on in the next miniblock.
            if index + equal < self.len || !self.advance()? {
                return Ok((first_row, lines));
            }
            if self.base != key {
                return Ok((first_row, lines));
            }
            distance = 0;
            index = 0;
        }
    }

    /// The key at `row`, as its distance from the origin. Rows must be asked
    /// for in ascending order, and the chunk must hold `row`.
    #[inline]
    pub fn read_at(&mut self, row: usize) -> Result<u32, Error> {
        while row >= self.first_row + self.len {
            if !self.advance()? {
                return Err(Error::Unsupported(
                    "a column chunk holds fewer rows than its row group".into(),
                ));
            }
        }
        Ok(self.base + self.read_distance(row - self.first_row))
    }
}

/// The keys looked for in one walk over an ascending column chunk, and
/// what is found for them. Keys and the chunk's values are handled as
/// distances from the base of the miniblock the walk is in.
struct KeySearch<'a> {
    /// In strictly ascending order.
    keys: &'a [u32],
    /// Per key: the first row whose value is at least the key, and how many
    /// rows hold exactly the key.
    found: &'a mut [(u32, u32)],
    /// The place in `keys` of the key looked for now.
    next: usize,
    /// Whether the first row of the key looked for is found, and the row
    /// before the one the walk is at holds the key: more rows may.
    is_open: bool,
    base: u32,
    /// How far above the base the key looked for is; the largest value
    /// there is once no key is left.
    wanted: u32,
}

impl KeySearch<'_> {
    /// Moves on to the key after the one looked for.
    #[inline(always)]
    fn advance(&mut self) {
        self.is_open = false;
        self.next += 1;
        self.wanted = match self.keys.get(self.next) {
            Some(key) => key.wrapping_sub(self.base),
            None => u32::MAX,
        };
    }

    /// Takes `base` as what distances are counted from, before the value at
    /// `row` is walked. No value from there on is below `base`.
    fn rebase(&mut self, base: u32, row: usize) {
        self.base = base;
        if self.is_open && self.keys[self.next] != base {
            self.is_open = false;
            self.next += 1;
        }
        if !self.is_open {
            while let Some(key) = self.keys.get(self.next)
                && *key < base
            {
                self.found[self.next] = (row as u32, 0);
                self.next += 1;
            }
        }
        self.wanted = match self.keys.get(self.next) {
            Some(key) => key - base,
            None => u32::MAX,
        };
    }

    /// Walks the value at `row`, which is `distance` above the base.
    #[inline(always)]
    fn take_value(&mut self, distance: u32, row: usize) {
        while self.wanted <= distance {
            if self.wanted == distance {
                if !self.is_open {
                    self.found[self.next] = (row as u32, 0);
                    self.is_open = true;
                }
                self.found[self.next].1 += 1;
                return;
            }
            if !self.is_open {
                self.found[self.next] = (row as u32, 0);
            }
            self.advance();
        }
    }

    /// Walks the sixteen values from `row` on, the last of which is `end`
    /// above the base and not below the key looked for: `low` and `high`
    /// hold how far each is above the value before it, and the value before
    /// the first is `before` above the base. No value is more than 16 bits
    /// above the base.
    ///
    /// # Safety
    ///
    /// The processor has the vector instructions of its architecture's
    /// baseline, as every aarch64 processor does.
    #[cfg(target_arch = "aarch64")]
    #[inline(always)]
    unsafe fn take_sixteen(
        &mut self,
        low: std::arch::aarch64::uint16x8_t,
        high: std::arch::aarch64::uint16x8_t,
        before: u16,
        row: usize,
        end: u32,
    ) {
        use std::arch::aarch64::*;
        // SAFETY: the intrinsics work on values in registers only.
        unsafe {
            // Each value's distance from the base: the running sum of the
            // differences.
            let zero = vdupq_n_u16(0);
            let mut low = vaddq_u16(low, vextq_u16::<7>(zero, low));
            let mut high = vaddq_u16(high, vextq_u16::<7>(zero, high));
            low = vaddq_u16(low, vextq_u16::<6>(zero, low));
            high = vaddq_u16(high, vextq_u16::<6>(zero, high));
            low = vaddq_u16(low, vextq_u16::<4>(zero, low));
            high = vaddq_u16(high, vextq_u16::<4>(zero, high));
            low = vaddq_u16(low, vdupq_n_u16(before));
            high = vaddq_u16(high, vdupq_laneq_u16::<7>(low));
            loop {
                let wanted = vdupq_n_u16(self.wanted as u16);
                // A lane goes down by one for each value counted.
                let below = vaddq_u16(vcltq_u16(low, wanted), vcltq_u16(high, wanted));
                let not_above = vaddq_u16(vcleq_u16(low, wanted), vcleq_u16(high, wanted));
                let below = usize::from(vaddvq_u16(below).wrapping_neg());
                let not_above = usize::from(vaddvq_u16(not_above).wrapping_neg());
                if !self.is_open {
                    self.found[self.next] = ((row + below) as u32, 0);
                }
                self.found[self.next].1 += (not_above - below) as u32;
                // A key the sixteen's last value holds may go on after it.
                if not_above == 16 {
                    self.is_open = true;
                    return;
                }
                self.advance();
                if self.wanted > end {
                    return;
                }
            }
        }
    }

    /// Walks the miniblock of `len` values from `first_row` on, whose
    /// differences, `width` bits each and raised by `min_delta`, are packed
    /// from byte `packed_byte` of `bytes`. Returns how far its last value is
    /// above the base. Fails for values that descend or span more than 32
    /// bits.
    #[allow(clippy::too_many_arguments)]
    #[inline(always)]
    fn walk_miniblock(
        &mut self,
        bytes: &[u8],
        packed_byte: usize,
        width: u32,
        min_delta: i64,
        len: usize,
        values_per_miniblock: usize,
        first_row: usize,
    ) -> Result<u32, Error> {
        let mut total = 0u32;
        let mut done = 0;
        // Differences that fit a byte and add up to 16 bits at most are
        // added up sixteen at a time; a sixteen is looked into only when
        // the key looked for is not above its last value.
        #[cfg(target_arch = "aarch64")]
        {
            let largest_delta = min_delta.saturating_add((1i64 << width.min(62)) - 1);
            let is_narrow = (1..=8).contains(&width)
                && min_delta >= 0
                && largest_delta <= 255
                && largest_delta * values_per_miniblock as i64 <= i64::from(u16::MAX);
            if is_narrow {
                use std::arch::aarch64::*;
                let unpacker = SixteenUnpacker::new(width as usize);
                let mut byte = packed_byte;
                // SAFETY: the sixteen bytes an unpacking loads are checked
                // to lie inside `bytes`.
                unsafe {
                    let raise = vdupq_n_u16(min_delta as u16);
                    while done + 16 <= len && byte + 16 <= bytes.len() {
                        let (low, high) = unpacker.unpack(bytes.as_ptr().add(byte));
                        let (low, high) = (vaddq_u16(low, raise), vaddq_u16(high, raise));
                        let end = total + u32::from(vaddvq_u16(vaddq_u16(low, high)));
                        if end >= self.wanted {
                            self.take_sixteen(low, high, total as u16, first_row + done, end);
                        }
                        total = end;
                        done += 16;
                        byte += 2 * width as usize;
                    }
                }
            }
        }
        for place in done..len {
            let packed = if width == 0 {
                0
            } else if width <= MAX_WORD_WIDTH {
                read_bits(bytes, packed_byte * 8 + place * width as usize, width)
            } else {
                return Err(AscendingKeys::fail_wide());
            };
            let delta = min_delta.wrapping_add(packed as i64);
            if delta < 0 {
                return Err(AscendingKeys::fail_descending());
            }
            total = u32::try_from(delta)
                .ok()
                .and_then(|delta| total.checked_add(delta))
                .ok_or_else(AscendingKeys::fail_wide)?;
            self.take_value(total, first_row + place);
        }
        Ok(total)
    }
}

impl AscendingKeys {
    /// For each of `keys`, given as distances from the origin in strictly
    /// ascending order, writes to its place of `found` the first row of
    /// `chunk` whose key is at least it and how many rows hold exactly it.
    /// Past the last key, the row is the chunk's row count. `found` has a
    /// place per key, and `origin` is as for [`new`](Self::new).
    ///
    /// The chunk is walked once, however many keys are looked for. Fails
    /// for a chunk with a page in another encoding, or whose keys do not
    /// ascend.
    pub fn find_rows(
        chunk: &ColumnChunkPages,
        origin: i64,
        keys: &[u32],
        found: &mut [(u32, u32)],
    ) -> Result<(), Error> {
        let pages = Self::new(chunk, origin)?.pages.collect();
        Self::find_rows_in_pages(pages, origin, keys, found)
    }

    /// [`find_rows`](Self::find_rows) for the pages a cursor would walk,
    /// which with `origin` are as for [`from_pages`](Self::from_pages).
    pub fn find_rows_in_pages(
        pages: Vec<(Bytes, usize)>,
        origin: i64,
        keys: &[u32],
        found: &mut [(u32, u32)],
    ) -> Result<(), Error> {
        assert_eq!(keys.len(), found.len());
        let origin = origin as u32;
        let mut search = KeySearch {
            keys,
            found,
            next: 0,
            is_open: false,
            base: 0,
            wanted: u32::MAX,
        };
        let mut row = 0;
        let mut last = 0u32;
        for (bytes, _) in pages {
            let mut position = 0;
            let values_per_block = read_uvarint(&bytes, &mut position) as usize;
            let miniblocks_per_block = read_uvarint(&bytes, &mut position) as usize;
            let value_count = read_uvarint(&bytes, &mut position) as usize;
            let first = read_zigzag_varint(&bytes, &mut position);
            if !(1..=MAX_MINIBLOCKS).contains(&miniblocks_per_block)
                || values_per_block < miniblocks_per_block
            {
                return Err(Error::Unsupported(
                    "a delta-packed page with an unexpected block layout".into(),
                ));
            }
            if value_count == 0 {
                continue;
            }
            let values_per_miniblock = values_per_block / miniblocks_per_block;
            // A page starts with its first key, which has no difference.
            let first = (first as u32).wrapping_sub(origin);
            if first >= 1 << 31 {
                return Err(Self::fail_wide());
            }
            if row > 0 && first < last {
                return Err(Self::fail_descending());
            }
            search.rebase(first, row);
            search.take_value(0, row);
            row += 1;
            last = first;
            let mut left_in_page = value_count - 1;
            while left_in_page > 0 {
                let min_delta = read_zigzag_varint(&bytes, &mut position);
                let mut widths = [0u8; MAX_MINIBLOCKS];
                widths[..miniblocks_per_block]
                    .copy_from_slice(&bytes[position..position + miniblocks_per_block]);
                position += miniblocks_per_block;
                for width in &widths[..miniblocks_per_block] {
                    if left_in_page == 0 {
                        break;
                    }
                    let len = left_in_page.min(values_per_miniblock);
                    search.rebase(last, row);
                    let sum = search.walk_miniblock(
                        &bytes,
                        position,
                        u32::from(*width),
                        min_delta,
                        len,
                        values_per_miniblock,
                        row,
                    )?;
                    last = last
                        .checked_add(sum)
                        .filter(|last| *last < 1 << 31)
                        .ok_or_else(Self::fail_wide)?;
                    position += (values_per_miniblock * usize::from(*width)).div_ceil(8);
                    left_in_page -= len;
                    row += len;
                }
            }
        }
        // Keys past the chunk's last are of the row after its last.
        if search.is_open {
            search.next += 1;
        }
        let next = search.next;
        for found in &mut search.found[next..] {
            *found = (row as u32, 0);
        }
        Ok(())
    }
}

/// One miniblock of a [`KeyDirectory`].
struct PlacedKeys {
    first_row: u32,
    len: u32,
    /// The key before the miniblock's first. A page's first key stands as
    /// a miniblock of its own, with no differences: there, that key.
    base: u32,
    /// The miniblock's last key.
    last: u32,
    /// Where in its page the miniblock's differences are packed.
    packed_byte: u32,
    page: u16,
    width: u8,
    /// Whether the differences are added up by sixteens: they fit a byte,
    /// their sum 16 bits, and there are `MAX_SUMMED_LEN` at most.
    is_summed_by_sixteens: bool,
    min_delta: i64,
}

/// Where the keys of an ascending `DELTA_BINARY_PACKED` column chunk lie:
/// any row's key is read, and any key's row found, without walking the keys
/// before it. Keys are handled as their distance from an origin, as an
/// [`AscendingKeys`] handles them.
pub struct KeyDirectory {
    pages: Vec<Bytes>,
    miniblocks: Vec<PlacedKeys>,
    row_count: usize,
}

impl KeyDirectory {
    /// The directory of the pages a cursor over them would walk: `pages`
    /// and `origin` are as for [`AscendingKeys::from_pages`].
    pub fn from_pages(pages: Vec<(Bytes, usize)>, origin: i64) -> Result<Self, Error> {
        Self::place(AscendingKeys::from_pages(pages, origin), None)
    }

    /// The directory of `chunk`, which also writes to `starts` which rows
    /// hold a key that differs from the key of the row before them. The
    /// chunk's first row is such a row. Bit `row % 64` of word `row / 64`
    /// is the row's; `starts` holds a word for every 64 rows begun, and the
    /// bits past the last row are zero. `origin` is as for
    /// [`AscendingKeys::new`].
    pub fn new_marking_starts(
        chunk: &ColumnChunkPages,
        origin: i64,
        starts: &mut [u64],
    ) -> Result<Self, Error> {
        Self::place(AscendingKeys::new(chunk, origin)?, Some(starts))
    }

    fn place(mut keys: AscendingKeys, mut starts: Option<&mut [u64]>) -> Result<Self, Error> {
        let pages: Vec<Bytes> = keys
            .pages
            .as_slice()
            .iter()
            .map(|(bytes, _)| bytes.clone())
            .collect();
        let mut miniblocks = Vec::new();
        // The row after a page's first is the first of a miniblock, so the
        // marks are gathered by sixteens of the rows from the second on.
        let mut masks = match &starts {
            Some(starts) => vec![0u16; starts.len() * 4 + 1],
            None => Vec::new(),
        };
        let mut miniblock_masks = Vec::new();
        loop {
            let key_before = keys.last;
            let is_chunk_start = keys.first_row + keys.len == 0;
            let is_page_start = keys.left_in_page == 0;
            if !keys.advance_summing(false)? {
                break;
            }
            let mut placed = PlacedKeys {
                first_row: keys.first_row as u32,
                len: keys.len as u32,
                base: keys.base,
                last: keys.last,
                packed_byte: 0,
                page: u16::try_from(pages.len() - keys.pages.len() - 1)
                    .map_err(|_| Error::Unsupported("a column chunk of too many pages".into()))?,
                width: 0,
                is_summed_by_sixteens: false,
                min_delta: 0,
            };
            if is_page_start {
                miniblocks.reserve(keys.left_in_page / keys.values_per_miniblock + 2);
                if starts.is_some() && !is_chunk_start && keys.base != key_before {
                    let place = keys.first_row - 1;
                    masks[place / 16] |= 1 << (place % 16);
                }
                miniblocks.push(placed);
                continue;
            }
            placed.packed_byte = u32::try_from(keys.packed_bit / 8)
                .map_err(|_| Error::Unsupported("a page of more than 4 GiB".into()))?;
            placed.width = keys.width as u8;
            placed.min_delta = keys.min_delta;
            let place = keys.first_row - 1;
            if keys.is_narrow {
                // The walk left the differences alone: they are added up
                // here, in the pass that tells which of them are zero.
                let is_aligned = starts.is_some() && place % 16 == 0;
                let sum = if keys.width == 0 {
                    0
                } else if is_aligned {
                    let masks = &mut masks[place / 16..];
                    mark_nonzero(&keys.bytes, keys.packed_bit, keys.width, keys.len, masks)
                } else {
                    miniblock_masks.clear();
                    miniblock_masks.resize(keys.len.div_ceil(16), 0u16);
                    let sum = mark_nonzero(
                        &keys.bytes,
                        keys.packed_bit,
                        keys.width,
                        keys.len,
                        &mut miniblock_masks,
                    );
                    if starts.is_some() {
                        for index in 0..keys.len {
                            let differs = miniblock_masks[index / 16] >> (index % 16) & 1;
                            masks[(place + index) / 16] |= differs << ((place + index) % 16);
                        }
                    }
                    sum
                };
                if starts.is_some() && keys.raise > 0 {
                    for place in place..place + keys.len {
                        masks[place / 16] |= 1 << (place % 16);
                    }
                }
                keys.last = (keys.len as u32)
                    .checked_mul(u32::from(keys.raise))
                    .and_then(|raised| raised.checked_add(sum))
                    .and_then(|sum| keys.base.checked_add(sum))
                    .filter(|last| *last < 1 << 31)
                    .ok_or_else(AscendingKeys::fail_wide)?;
                placed.last = keys.last;
                placed.is_summed_by_sixteens = keys.width > 0 && keys.len <= MAX_SUMMED_LEN;
            } else if starts.is_some() {
                let mut previous = 0;
                for (index, distance) in keys.wide[..keys.len].iter().enumerate() {
                    let place = place + index;
                    masks[place / 16] |= u16::from(*distance != previous) << (place % 16);
                    previous = *distance;
                }
            }
            miniblocks.push(placed);
        }
        if let Some(starts) = starts.as_deref_mut() {
            let mut carried = u64::from(keys.first_row > 0);
            for (word, masks) in starts.iter_mut().zip(masks.chunks_exact(4)) {
                let later = u64::from(masks[0])
                    | u64::from(masks[1]) << 16
                    | u64::from(masks[2]) << 32
                    | u64::from(masks[3]) << 48;
                *word = later << 1 | carried;
                carried = later >> 63;
            }
        }
        Ok(Self {
            pages,
            miniblocks,
            row_count: keys.first_row,
        })
    }

    /// The distance of the value `count` places into `placed` from its
    /// base: the sum of its first `count` differences.
    #[inline]
    fn sum_differences(&self, placed: &PlacedKeys, count: usize) -> u32 {
        let bytes = &self.pages[usize::from(placed.page)];
        let first_bit = placed.packed_byte as usize * 8;
        let width = u32::from(placed.width);
        if placed.is_summed_by_sixteens {
            let mut sums = [0u16; MAX_SUMMED_LEN / 16];
            let raise = placed.min_delta as u16;
            return u32::from(sum_sixteens(
                bytes, first_bit, width, raise, count, &mut sums,
            ));
        }
        let mut sum = 0u32;
        for index in 0..count {
            let packed = match width {
                0 => 0,
                _ => read_bits(bytes, first_bit + index * width as usize, width),
            };
            sum = sum.wrapping_add(placed.min_delta.wrapping_add(packed as i64) as u32);
        }
        sum
    }

    /// The key at `row`, as its distance from the origin. The chunk must
    /// hold the row.
    #[inline]
    pub fn read_at(&self, row: usize) -> u32 {
        // Miniblocks hold much the same number of rows each.
        let mut index = row * self.miniblocks.len() / self.row_count;
        while self.miniblocks[index].first_row as usize > row {
            index -= 1;
        }
        while (self.miniblocks[index].first_row + self.miniblocks[index].len) as usize <= row {
            index += 1;
        }
        let placed = &self.miniblocks[index];
        placed.base + self.sum_differences(placed, row + 1 - placed.first_row as usize)
    }

    /// The first row whose key is at least `key`, given as its distance
    /// from the origin, and how many rows hold exactly `key`. Past the last
    /// key, the row is the chunk's row count.
    #[inline]
    pub fn find_rows(&self, key: u32) -> (usize, usize) {
        let (Some(first), Some(last)) = (self.miniblocks.first(), self.miniblocks.last()) else {
            return (0, 0);
        };
        if key > last.last {
            return (self.row_count, 0);
        }
        // Keys lie much the same distance apart.
        let span = u64::from(last.last - first.base).max(1);
        let ahead = u64::from(key.saturating_sub(first.base));
        let mut index = (ahead * (self.miniblocks.len() - 1) as u64 / span) as usize;
        while index > 0 && self.miniblocks[index - 1].last >= key {
            index -= 1;
        }
        while self.miniblocks[index].last < key {
            index += 1;
        }
        let placed = &self.miniblocks[index];
        if key < placed.base {
            return (placed.first_row as usize, 0);
        }
        let distance = key - placed.base;
        let len = placed.len as usize;
        let (below, is_found) = if placed.is_summed_by_sixteens {
            let bytes = &self.pages[usize::from(placed.page)];
            let first_bit = placed.packed_byte as usize * 8;
            let width = u32::from(placed.width);
            let raise = placed.min_delta as u16;
            // The miniblock's last key is not below `key`, so the distance
            // fits the 16 bits the miniblock's distances do.
            let distance = distance as u16;
            let mut sums = [u16::MAX; MAX_SUMMED_LEN / 16];
            sum_sixteens(bytes, first_bit, width, raise, len, &mut sums);
            let sixteen = AscendingKeys::count_values_below(&sums, distance);
            let carry = match sixteen.checked_sub(1) {
                Some(before) => sums[before],
                None => 0,
            };
            let mut distances = [u16::MAX; 16];
            sum_running_sixteen(
                bytes,
                first_bit + sixteen * 16 * width as usize,
                width,
                raise,
                carry,
                (len - sixteen * 16).min(16),
                &mut distances,
            );
            let below = AscendingKeys::count_values_below(&distances, distance);
            (sixteen * 16 + below, distances[below] == distance)
        } else {
            let mut below = 0;
            while self.sum_differences(placed, below + 1) < distance {
                below += 1;
            }
            (below, self.sum_differences(placed, below + 1) == distance)
        };
        let row = placed.first_row as usize + below;
        if !is_found {
            return (row, 0);
        }
        let mut rows = 1;
        while row + rows < self.row_count && self.read_at(row + rows) == key {
            rows += 1;
        }
        (row, rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Blocks of 64 values in 2 miniblocks of 32, every miniblock `width`
    /// bits wide.
    fn encode(values: &[i64], width: u32) -> Vec<u8> {
        let push_zigzag = |page: &mut Vec<u8>, value: i64| {
            let mut zigzagged = ((value << 1) ^ (value >> 63)) as u64;
            while zigzagged >= 0x80 {
                page.push(zigzagged as u8 | 0x80);
                zigzagged >>= 7;
            }
            page.push(zigzagged as u8);
        };
        let mut page = vec![64u8, 2, values.len() as u8];
        push_zigzag(&mut page, values[0]);
        let deltas: Vec<i64> = values.windows(2).map(|pair| pair[1] - pair[0]).collect();
        for block in deltas.chunks(64) {
            let min_delta = *block.iter().min().unwrap();
            push_zigzag(&mut page, min_delta);
            page.extend_from_slice(&[width as u8, width as u8]);
            let mut bits = 0u128;
            let mut bit_count = 0;
            for index in 0..block.len().div_ceil(32) * 32 {
                let packed = block
                    .get(index)
                    .map_or(0, |delta| (delta - min_delta) as u128);
                bits |= packed << bit_count;
                bit_count += width;
                while bit_count >= 8 {
                    page.push(bits as u8);
                    bits >>= 8;
                    bit_count -= 8;
                }
            }
        }
        page
    }

    fn open(values: &[i64], width: u32) -> AscendingKeys {
        let page = encode(values, width);
        let chunk = ColumnChunkPages::from_page_bodies(vec![(
            Encoding::DELTA_BINARY_PACKED,
            values.len(),
            page,
        )]);
        AscendingKeys::new(&chunk, values[0]).unwrap()
    }

    #[test]
    fn a_key_is_found_with_every_row_that_holds_it() {
        // Key 107 fills rows 3 to 72, which lie in three miniblocks.
        let values = [vec![100, 100, 103], vec![107; 70], vec![110, 135]].concat();
        let mut keys = open(&values, 5);

        let found = [0, 3, 7, 8, 35, 36].map(|key| keys.seek(key).unwrap());

        assert_eq!(found, [(0, 2), (2, 1), (3, 70), (73, 0), (74, 1), (75, 0)]);
    }

    #[test]
    fn keys_far_apart_are_found_too() {
        let values = [5, 70_000, 70_001, 9_000_000, 9_000_000, 9_500_000];
        let mut keys = open(&values, 24);

        let found = [69_995, 8_999_995, 9_499_996].map(|key| keys.seek(key).unwrap());

        assert_eq!(found, [(1, 1), (3, 2), (6, 0)]);
    }

    #[test]
    fn the_key_of_a_row_is_read() {
        let values: Vec<i64> = (0..40).map(|index| 1000 + index * index).collect();
        let mut keys = open(&values, 7);

        let read = [0, 4, 33, 39].map(|row| keys.read_at(row).unwrap());

        assert_eq!(read, [0, 16, 1089, 1521]);
    }

    /// The rows found for `keys` in a chunk of `values` packed `width`
    /// bits wide, in one walk over it.
    fn find_in_one_walk<const COUNT: usize>(
        values: &[i64],
        width: u32,
        keys: [u32; COUNT],
    ) -> [(u32, u32); COUNT] {
        let chunk = ColumnChunkPages::from_page_bodies(vec![(
            Encoding::DELTA_BINARY_PACKED,
            values.len(),
            encode(values, width),
        )]);
        let mut found = [(0, 0); COUNT];
        AscendingKeys::find_rows(&chunk, values[0], &keys, &mut found).unwrap();
        found
    }

    #[test]
    fn one_walk_finds_a_key_with_every_row_that_holds_it() {
        // Key 107 fills rows 3 to 72, which lie in three miniblocks.
        let values = [vec![100, 100, 103], vec![107; 70], vec![110, 135]].concat();

        let found = find_in_one_walk(&values, 5, [0, 3, 7, 8, 35, 36]);

        assert_eq!(found, [(0, 2), (2, 1), (3, 70), (73, 0), (74, 1), (75, 0)]);
    }

    #[test]
    fn one_walk_finds_keys_anywhere_in_a_miniblock() {
        // Row `3 * key` is the first of the three that hold `key`.
        let values: Vec<i64> = (0..40 * 3).map(|row| 500 + row / 3).collect();

        let found = find_in_one_walk(&values, 1, [0, 4, 5, 10, 11, 20, 21, 31, 39, 40]);

        let expected = [0, 4, 5, 10, 11, 20, 21, 31, 39].map(|key| (3 * key, 3));
        assert_eq!(found[..9], expected);
        assert_eq!(found[9], (120, 0));
    }

    #[test]
    fn one_walk_finds_keys_far_apart() {
        let values = [5, 70_000, 70_001, 9_000_000, 9_000_000, 9_500_000];

        let found = find_in_one_walk(&values, 24, [69_995, 8_999_995, 9_499_996]);

        assert_eq!(found, [(1, 1), (3, 2), (6, 0)]);
    }

    #[test]
    fn one_walk_refuses_keys_that_descend() {
        let chunk = ColumnChunkPages::from_page_bodies(vec![(
            Encoding::DELTA_BINARY_PACKED,
            4,
            encode(&[10, 12, 11, 15], 4),
        )]);

        let walked = AscendingKeys::find_rows(&chunk, 10, &[1], &mut [(0, 0)]);

        assert!(walked.is_err());
    }

    fn place(values: &[i64], width: u32) -> KeyDirectory {
        let pages = vec![(Bytes::from(encode(values, width)), values.len())];
        KeyDirectory::from_pages(pages, values[0]).unwrap()
    }

    #[test]
    fn a_directory_marks_the_rows_that_start_a_new_key() {
        // Rows 0, 2, 3, 73 and 74 hold a key the row before them does not.
        let values = [vec![100, 100, 103], vec![107; 70], vec![110, 135]].concat();
        let chunk = ColumnChunkPages::from_page_bodies(vec![(
            Encoding::DELTA_BINARY_PACKED,
            values.len(),
            encode(&values, 5),
        )]);
        let mut starts = [0u64; 2];

        KeyDirectory::new_marking_starts(&chunk, 100, &mut starts).unwrap();

        assert_eq!(starts, [0b1101, 0b11 << 9]);
    }

    #[test]
    fn a_directory_finds_a_key_with_every_row_that_holds_it() {
        // Key 107 fills rows 3 to 72, which lie in three miniblocks.
        let values = [vec![100, 100, 103], vec![107; 70], vec![110, 135]].concat();
        let keys = place(&values, 5);

        let found = [36, 7, 0, 35, 3, 8].map(|key| keys.find_rows(key));

        assert_eq!(found, [(75, 0), (3, 70), (0, 2), (74, 1), (2, 1), (73, 0)]);
    }

    #[test]
    fn a_directory_finds_keys_far_apart() {
        let values = [5, 70_000, 70_001, 9_000_000, 9_000_000, 9_500_000];
        let keys = place(&values, 24);

        let found = [9_499_996, 69_995, 8_999_995].map(|key| keys.find_rows(key));

        assert_eq!(found, [(6, 0), (1, 1), (3, 2)]);
    }

    #[test]
    fn a_directory_reads_the_key_of_any_row() {
        let values: Vec<i64> = (0..40).map(|index| 1000 + index * index).collect();
        let keys = place(&values, 7);

        let read = [39, 0, 33, 4].map(|row| keys.read_at(row));

        assert_eq!(read, [1521, 0, 1089, 16]);
    }

    #[test]
    fn copied_pages_hold_the_same_keys() {
        let values: Vec<i64> = (0..40).map(|index| 1000 + index * index).collect();
        let page = encode(&values, 7);
        let chunk = ColumnChunkPages::from_page_bodies(vec![(
            Encoding::DELTA_BINARY_PACKED,
            values.len(),
            page,
        )]);

        let pages = AscendingKeys::copy_pages(&chunk).unwrap();

        let mut keys = AscendingKeys::from_pages(pages, 1000);
        assert_eq!(keys.read_at(39).unwrap(), 1521);
    }

    #[test]
    fn keys_that_descend_are_refused() {
        let mut keys = open(&[10, 12, 11, 15], 4);

        let found = keys.seek(5);

        assert!(found.is_err());
    }
}
