//! A set of dictionary indices that many indices are tested against at once.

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
