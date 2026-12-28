//! A set of dictionary indices that many indices are tested against at once.

use super::bits::read_bits;

/// The bytes of one block of the set's bits: as many as four table lookups
/// of 64 bytes reach with the low eight bits of an index's byte.
const BLOCK_BYTES: usize = 256;

/// The most blocks the indices are tested against sixteen at a time; a set
/// with more is tested an index at a time.
const MAX_VECTOR_BLOCKS: usize = 4;

pub struct IndexSet {
    /// One bit per index, in whole blocks.
    bits: Vec<u8>,
}

impl IndexSet {
    /// The set of the indices whose place in `is_member` holds `true`.
    pub fn new(is_member: &[bool]) -> Self {
        let mut bits = vec![0u8; is_member.len().div_ceil(8).div_ceil(BLOCK_BYTES) * BLOCK_BYTES];
        for (index, _) in is_member.iter().enumerate().filter(|(_, member)| **member) {
            bits[index / 8] |= 1 << (index % 8);
        }
        Self { bits }
    }

    /// Whether `index` is in the set. An index the set was not built for is
    /// not.
    #[inline(always)]
    pub fn contains(&self, index: u32) -> bool {
        self.bits
            .get(index as usize / 8)
            .is_some_and(|byte| byte >> (index % 8) & 1 != 0)
    }

    /// Whether each of the sixteen indices in `low` and `high` is in the
    /// set: all the bits of an index's byte are set if it is, none if not.
    ///
    /// # Safety
    ///
    /// The set has `MAX_VECTOR_BLOCKS` blocks at most.
    #[cfg(target_arch = "aarch64")]
    #[inline(always)]
    unsafe fn test_sixteen(
        &self,
        low: std::arch::aarch64::uint16x8_t,
        high: std::arch::aarch64::uint16x8_t,
    ) -> std::arch::aarch64::uint8x16_t {
        use std::arch::aarch64::*;
        const BIT_OF_PLACE: [u8; 16] = [1, 2, 4, 8, 16, 32, 64, 128, 0, 0, 0, 0, 0, 0, 0, 0];
        // SAFETY: each table is 64 bytes inside a block of `bits`.
        unsafe {
            // An index's bit is bit `index % 8` of byte `index / 8`, which
            // is byte `index / 8 % 256` of block `index / 2048`.
            let byte = vcombine_u8(vshrn_n_u16::<3>(low), vshrn_n_u16::<3>(high));
            let block = vshrq_n_u8::<3>(vcombine_u8(vshrn_n_u16::<8>(low), vshrn_n_u16::<8>(high)));
            let mut bytes = vdupq_n_u8(0);
            for index in 0..self.bits.len() / BLOCK_BYTES {
                let tables = self.bits.as_ptr().add(index * BLOCK_BYTES);
                // A lookup yields zero for a place past its 64 bytes, which
                // a place before them wraps around to.
                let mut in_block = vqtbl4q_u8(vld1q_u8_x4(tables), byte);
                for table in 1..BLOCK_BYTES / 64 {
                    in_block = vorrq_u8(
                        in_block,
                        vqtbl4q_u8(
                            vld1q_u8_x4(tables.add(table * 64)),
                            vsubq_u8(byte, vdupq_n_u8(table as u8 * 64)),
                        ),
                    );
                }
                let is_block = vceqq_u8(block, vdupq_n_u8(index as u8));
                bytes = vorrq_u8(bytes, vandq_u8(in_block, is_block));
            }
            let place = vandq_u8(vcombine_u8(vmovn_u16(low), vmovn_u16(high)), vdupq_n_u8(7));
            vtstq_u8(bytes, vqtbl1q_u8(vld1q_u8(BIT_OF_PLACE.as_ptr()), place))
        }
    }

    /// Writes to `rows`, in order, `first_row` plus the place of each of
    /// `indices` that is in the set, and returns how many those are. `rows`
    /// holds at least as many places as `indices`.
    pub fn find_members(&self, indices: &[u16], first_row: u32, rows: &mut [u32]) -> usize {
        let rows = &mut rows[..indices.len()];
        let mut found = 0;
        let mut tested = 0;
        #[cfg(target_arch = "aarch64")]
        if self.bits.len() <= MAX_VECTOR_BLOCKS * BLOCK_BYTES {
            use std::arch::aarch64::*;
            const ONE_BIT_PER_LANE: u64 = 0x1111_1111_1111_1111;
            // SAFETY: sixteen indices are loaded at `tested`, checked to lie
            // inside `indices`, and the set is small enough to be tested.
            unsafe {
                while tested + 16 <= indices.len() {
                    let low = vld1q_u16(indices.as_ptr().add(tested));
                    let high = vld1q_u16(indices.as_ptr().add(tested + 8));
                    let is_member = self.test_sixteen(low, high);
                    // Four bits per lane, of which one is kept.
                    let members = vshrn_n_u16::<4>(vreinterpretq_u16_u8(is_member));
                    let mut members =
                        vget_lane_u64::<0>(vreinterpret_u64_u8(members)) & ONE_BIT_PER_LANE;
                    while members != 0 {
                        rows[found] = first_row + (tested as u32) + members.trailing_zeros() / 4;
                        found += 1;
                        members &= members - 1;
                    }
                    tested += 16;
                }
            }
        }
        for (place, index) in indices.iter().enumerate().skip(tested) {
            rows[found] = first_row + place as u32;
            found += usize::from(self.contains(u32::from(*index)));
        }
        found
    }

    /// Writes to `masks` which of `indices` are in the set: bit `place % 16`
    /// of mask `place / 16` is the index's at `place`. `masks` holds a mask
    /// per sixteen indices begun; the bits past the last index are zero.
    pub fn mark_members(&self, indices: &[u16], masks: &mut [u16]) {
        let masks = &mut masks[..indices.len().div_ceil(16)];
        let mut marked = 0;
        #[cfg(target_arch = "aarch64")]
        if self.bits.len() <= MAX_VECTOR_BLOCKS * BLOCK_BYTES {
            use std::arch::aarch64::*;
            const BIT_OF_LANE: [u8; 16] =
                [1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128];
            // SAFETY: sixteen indices are loaded at `16 * marked`, checked to
            // lie inside `indices`, and the set is small enough to be tested.
            unsafe {
                let bit_of_lane = vld1q_u8(BIT_OF_LANE.as_ptr());
                while marked * 16 + 16 <= indices.len() {
                    let low = vld1q_u16(indices.as_ptr().add(marked * 16));
                    let high = vld1q_u16(indices.as_ptr().add(marked * 16 + 8));
                    let bits = vandq_u8(self.test_sixteen(low, high), bit_of_lane);
                    let low_bits = u16::from(vaddv_u8(vget_low_u8(bits)));
                    let high_bits = u16::from(vaddv_u8(vget_high_u8(bits)));
                    masks[marked] = low_bits | high_bits << 8;
                    marked += 1;
                }
            }
        }
        for (mask, indices) in masks.iter_mut().zip(indices.chunks(16)).skip(marked) {
            *mask = 0;
            for (place, index) in indices.iter().enumerate() {
                *mask |= u16::from(self.contains(u32::from(*index))) << place;
            }
        }
    }
}

/// A mark for each row of a row group: bit `row % 8` of byte `row / 8`.
#[derive(Default)]
pub struct RowMarks {
    /// A byte per eight rows begun, then a word's worth that stay zero, so
    /// that marks are written and read several bytes at a time.
    bytes: Vec<u8>,
    row_count: usize,
}

impl RowMarks {
    /// Takes every mark away and makes room for those of `row_count` rows.
    pub fn reset(&mut self, row_count: usize) {
        self.bytes.clear();
        self.bytes.resize(row_count.div_ceil(64) * 8 + 8, 0);
        self.row_count = row_count;
    }

    /// How many rows are marked.
    pub fn count_rows(&self) -> usize {
        self.bytes
            .chunks_exact(8)
            .map(|word| {
                u64::from_le_bytes(word.try_into().expect("eight bytes")).count_ones() as usize
            })
            .sum()
    }

    /// The marks of the 64 rows from row `64 * word_index`, the first row's
    /// in the lowest bit: zero past the last row.
    #[inline(always)]
    pub fn read_word(&self, word_index: usize) -> u64 {
        let word = self.bytes[word_index * 8..word_index * 8 + 8]
            .try_into()
            .expect("eight bytes");
        u64::from_le_bytes(word)
    }

    /// Hands `visit` the marked rows, in order.
    #[inline(always)]
    pub fn visit_rows(&self, mut visit: impl FnMut(u32)) {
        for (word_index, word) in self.bytes.chunks_exact(8).enumerate() {
            let mut word = u64::from_le_bytes(word.try_into().expect("eight bytes"));
            while word != 0 {
                visit(word_index as u32 * 64 + word.trailing_zeros());
                word &= word - 1;
            }
        }
    }

    /// Replaces what `rows` holds with the marked rows, in order.
    pub fn list_rows(&self, rows: &mut Vec<u32>) {
        rows.clear();
        rows.reserve(self.row_count);
        let mut found = 0;
        // SAFETY: a row is written for a set bit, and only bits of rows
        // below `row_count` are ever set, which `rows` has room for.
        unsafe {
            let out = rows.as_mut_ptr();
            for (word_index, word) in self.bytes.chunks_exact(8).enumerate() {
                let mut word = u64::from_le_bytes(word.try_into().expect("eight bytes"));
                while word != 0 {
                    *out.add(found) = word_index as u32 * 64 + word.trailing_zeros();
                    found += 1;
                    word &= word - 1;
                }
            }
            rows.set_len(found);
        }
    }
}

/// The flag of a dictionary index that is in the set.
const MEMBER: u16 = 1;

/// The flag of an index past the dictionary the set was built for. Eight
/// flags, each shifted a bit further than the one before, keep the two
/// kinds apart.
const UNKNOWN: u16 = 1 << 8;

/// The widest indices that are tested eight at a time: eight of them are
/// loaded as one word of 128 bits.
const MAX_FLAGGED_WIDTH: u32 = 16;

/// Which indices of a dictionary are in a set, a flag an index, for testing
/// bit-packed indices as they are unpacked.
pub struct IndexFlags {
    /// A power of two of them, so that every index of as many bits has one.
    flags: Vec<u16>,
}

impl IndexFlags {
    /// The set of the indices whose place in `is_member` holds `true`, of a
    /// dictionary of as many values as `is_member` has places.
    pub fn new(is_member: &[bool]) -> Self {
        let mut flags = vec![UNKNOWN; is_member.len().next_power_of_two()];
        for (flag, member) in flags.iter_mut().zip(is_member) {
            *flag = u16::from(*member) * MEMBER;
        }
        Self { flags }
    }

    /// Marks the `count` rows from `first_row` on if `index` is in the set.
    /// Returns whether `index` is of the dictionary.
    pub fn mark_repeated_members(
        &self,
        index: u32,
        count: usize,
        first_row: usize,
        marks: &mut RowMarks,
    ) -> bool {
        let flag = self.flags.get(index as usize).copied().unwrap_or(UNKNOWN);
        if flag & MEMBER != 0 {
            assert!(first_row + count <= marks.row_count);
            for row in first_row..first_row + count {
                marks.bytes[row / 8] |= 1 << (row % 8);
            }
        }
        flag & UNKNOWN == 0
    }

    /// Tests `count` indices of `WIDTH` bits each, packed from the start of
    /// `packed`, and marks the rows of those in the set: the first index is
    /// of row `first_row`. Returns every flag met in one, the flag of an
    /// index past the dictionary somewhere in its high byte.
    #[inline(always)]
    fn mark_members_of_width<const WIDTH: usize>(
        &self,
        packed: &[u8],
        count: usize,
        first_row: usize,
        marks: &mut RowMarks,
    ) -> u16 {
        let mask = (1usize << WIDTH) - 1;
        assert!(self.flags.len() > mask && first_row + count <= marks.row_count);
        let mut met = 0u16;
        let mut place = 0;
        // Eight rows that start a byte of the marks fill it: the byte is
        // written without being read, so no eight waits on the one before.
        let fills_bytes = first_row % 8 == 0;
        while place + 8 <= count && place / 8 * WIDTH + 16 <= packed.len() {
            let first_byte = place / 8 * WIDTH;
            let word = u128::from_le_bytes(
                packed[first_byte..first_byte + 16]
                    .try_into()
                    .expect("sixteen bytes"),
            );
            let mut eight = 0u16;
            for lane in 0..8 {
                let index = (word >> (lane * WIDTH)) as usize & mask;
                // SAFETY: an index is at most `mask`, which the flags were
                // checked to reach past.
                eight |= unsafe { *self.flags.get_unchecked(index) } << lane;
            }
            met |= eight;
            let row = first_row + place;
            // SAFETY: the eight rows are below the marks' row count, and
            // the marks hold a word's worth of bytes past the last row's.
            unsafe {
                let byte = marks.bytes.as_mut_ptr().add(row / 8);
                if fills_bytes {
                    *byte = eight as u8;
                } else {
                    let two_bytes = byte as *mut u16;
                    let marked =
                        u16::from_le(two_bytes.read_unaligned()) | (eight & 0xFF) << (row % 8);
                    two_bytes.write_unaligned(marked.to_le());
                }
            }
            place += 8;
        }
        while place < count {
            let index = read_bits(packed, place * WIDTH, WIDTH as u32) as usize;
            let flag = self.flags[index];
            let row = first_row + place;
            marks.bytes[row / 8] |= ((flag & MEMBER) as u8) << (row % 8);
            met |= flag;
            place += 1;
        }
        met
    }

    /// Marks the rows of those of `count` indices that are in the set: the
    /// indices packed `width` bits each from bit `first_bit` of `packed`,
    /// the first being of row `first_row`. Returns whether every index is
    /// of the dictionary.
    pub fn mark_packed_members(
        &self,
        packed: &[u8],
        first_bit: usize,
        width: u32,
        count: usize,
        first_row: usize,
        marks: &mut RowMarks,
    ) -> bool {
        if width == 0 {
            return self.mark_repeated_members(0, count, first_row, marks);
        }
        if first_bit & 7 == 0 && width <= MAX_FLAGGED_WIDTH && self.flags.len() >> width != 0 {
            let packed = &packed[first_bit / 8..];
            macro_rules! dispatch_width {
                ($($width:literal)*) => {
                    match width {
                        $($width => self.mark_members_of_width::<$width>(
                            packed, count, first_row, marks,
                        ),)*
                        _ => unreachable!("the width was checked"),
                    }
                };
            }
            let met = dispatch_width!(1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16);
            return met >> 8 == 0;
        }
        assert!(first_row + count <= marks.row_count);
        let mut met = 0u16;
        for place in 0..count {
            let index = read_bits(packed, first_bit + place * width as usize, width) as usize;
            let flag = self.flags.get(index).copied().unwrap_or(UNKNOWN);
            let row = first_row + place;
            marks.bytes[row / 8] |= ((flag & MEMBER) as u8) << (row % 8);
            met |= flag;
        }
        met & UNKNOWN == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_places_of_the_indices_in_the_set_are_found() {
        let mut is_member = vec![false; 5000];
        for member in [0, 7, 300, 2047, 2048, 4999] {
            is_member[member] = true;
        }
        let set = IndexSet::new(&is_member);
        let indices: Vec<u16> = (0..40)
            .map(|place| [7, 8, 2048, 300, 4999, 5000, 0, 2047, 60000][place % 9])
            .collect();
        let mut rows = vec![0u32; indices.len()];

        let found = set.find_members(&indices, 100, &mut rows);

        let expected: Vec<u32> = (0..40)
            .filter(|place| ![1, 5, 8].contains(&(place % 9)))
            .map(|place| 100 + place as u32)
            .collect();
        assert_eq!(&rows[..found], expected);
    }

    #[test]
    fn the_indices_in_the_set_are_marked() {
        let mut is_member = vec![false; 3000];
        for member in [3, 2047, 2048, 2999] {
            is_member[member] = true;
        }
        let set = IndexSet::new(&is_member);
        let indices: Vec<u16> = (0..35)
            .map(|place| [3, 4, 2048, 2999, 3000, 2047, 9][place % 7])
            .collect();
        let mut masks = [u16::MAX; 3];

        set.mark_members(&indices, &mut masks);

        let is_marked = |place: usize| masks[place / 16] >> (place % 16) & 1 == 1;
        let marked: Vec<usize> = (0..48).filter(|place| is_marked(*place)).collect();
        let expected: Vec<usize> = (0..35)
            .filter(|place| [0, 2, 3, 5].contains(&(place % 7)))
            .collect();
        assert_eq!(marked, expected);
    }

    #[test]
    fn the_rows_of_packed_indices_in_the_set_are_marked() {
        // Twenty indices of three bits each: 0, 1, .. 7, 0, 1, ..
        let packed: Vec<u8> = (0..20u64)
            .fold((0u128, Vec::new()), |(bits, _), place| {
                let bits = bits | u128::from(place % 8) << (3 * place);
                (bits, bits.to_le_bytes().to_vec())
            })
            .1;
        let flags = IndexFlags::new(&[false, true, false, false, false, true, false, false]);
        let mut marks = RowMarks::default();
        marks.reset(30);

        let are_known = flags.mark_packed_members(&packed, 0, 3, 20, 5, &mut marks);

        let mut rows = Vec::new();
        marks.list_rows(&mut rows);
        assert!(are_known);
        assert_eq!(rows, [6, 10, 14, 18, 22]);
    }

    #[test]
    fn the_marked_rows_are_counted_and_visited_in_order() {
        // Twenty indices of three bits each: 0, 1, .. 7, 0, 1, ..
        let packed: Vec<u8> = (0..20u64)
            .fold((0u128, Vec::new()), |(bits, _), place| {
                let bits = bits | u128::from(place % 8) << (3 * place);
                (bits, bits.to_le_bytes().to_vec())
            })
            .1;
        let flags = IndexFlags::new(&[false, true, false, false, false, true, false, false]);
        let mut marks = RowMarks::default();
        marks.reset(30);
        flags.mark_packed_members(&packed, 0, 3, 20, 5, &mut marks);

        let mut visited = Vec::new();
        marks.visit_rows(|row| visited.push(row));

        assert_eq!(visited, [6, 10, 14, 18, 22]);
        assert_eq!(marks.count_rows(), 5);
        assert_eq!(
            marks.read_word(0),
            1 << 6 | 1 << 10 | 1 << 14 | 1 << 18 | 1 << 22
        );
    }

    #[test]
    fn an_index_past_the_dictionary_is_told() {
        let flags = IndexFlags::new(&[true, false, true]);
        let mut marks = RowMarks::default();
        marks.reset(8);

        let are_known = flags.mark_packed_members(&[0b11_10_01_00, 0, 0], 0, 2, 4, 0, &mut marks);

        assert!(!are_known);
    }

    #[test]
    fn one_index_is_looked_up() {
        let set = IndexSet::new(&[false, true, false]);

        let found = [0, 1, 2, 3, 70_000].map(|index| set.contains(index));

        assert_eq!(found, [false, true, false, false, false]);
    }

    #[test]
    fn a_set_too_large_for_the_tables_finds_its_members_too() {
        let mut is_member = vec![false; 40000];
        is_member[39999] = true;
        let set = IndexSet::new(&is_member);
        let indices = [39999u16; 20];
        let mut rows = [0u32; 20];

        let found = set.find_members(&indices, 0, &mut rows);

        assert_eq!(found, 20);
    }
}
