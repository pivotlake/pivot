//! The profit each nation's suppliers made in each year on the parts whose
//! name holds a given word: what the line items of those parts sold for,
//! less what their supplier asks for the part.
//!
//! Few parts have the word, and a line item counts only when its part is
//! one of them, so everything is arranged around asking that of every line
//! item cheaply and doing the rest for the few that pass:
//!
//! - The parts are read for their names; those with the word are a bit each
//!   in a set with a place per part key, and are then counted, so that a
//!   part has its place among them.
//! - Of what the suppliers ask for parts, the offers for such parts are
//!   kept a cache line a part, at the part's place, with the code of each
//!   supplier's nation: that is looked up once an offer, not once a line
//!   item. Offers are stored by part, so the table is filled a line after
//!   another.
//! - The year of every order is kept under the order's key, four bits each.
//!   The line items are stored by order key, so a row group reads its years
//!   from one short stretch of the table.
//! - The line items' part keys are read whole. The set is larger than a
//!   processor's own cache, so the keys of many row groups are gathered by
//!   range of the set and a range is asked all its keys at once. The
//!   supplier key, price, discount, quantity and order key are read for
//!   the rows that pass.

use std::sync::atomic::{AtomicI32, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::DataType;

use super::bits::{prefetch_at, prefetch_to_write_at};
use super::columns::{ByteArrayChunk, DeltaReader, IndexReader};
use super::huge::HugeWords;
use super::result::ResultValues;
use super::scan::{
    IndexConsumer, RowGroupConsumer, RowGroupPages, consume_indices, scan_row_groups,
};
use super::{Error, Literals, QueryContext};
use crate::ParquetTable;

pub const STATEMENT: &str = include_str!("statements/part_profit.sql");

/// How many lookups ahead of the one being made a table's memory is asked
/// for.
const LOOKUPS_AHEAD: usize = 32;

/// How many words ahead of the one being written a table's memory is asked
/// for.
const WORDS_AHEAD: usize = 64;

/// How many years the orders may be of: what four bits tell apart, less the
/// value that stands for no order.
const MAX_YEARS: usize = 15;

/// A table's row groups, one of its columns that holds keys, and the
/// largest of them.
struct KeyColumn {
    table: Arc<ParquetTable>,
    column: usize,
    largest_key: i64,
}

impl KeyColumn {
    /// Lists `table`'s row groups and reads the largest key their
    /// statistics tell of. Fails for a negative key.
    fn list(context: &QueryContext<'_>, table: &str, column: &str) -> Result<Self, Error> {
        let table = context.load_table(table)?;
        let column = context.find_column(&table, column)?;
        let mut largest_key = 0;
        for row_group in table.row_groups() {
            let (lowest, highest) = RowGroupPages::read_bounds_of(row_group, column)?;
            if lowest < 0 {
                return Err(Error::Unsupported("a negative key".into()));
            }
            largest_key = largest_key.max(highest);
        }
        Ok(Self {
            table,
            column,
            largest_key,
        })
    }

    /// The largest key, for a table whose keys are held in 32 bits.
    fn read_largest_as_u32(&self) -> Result<u32, Error> {
        u32::try_from(self.largest_key)
            .map_err(|_| Error::Unsupported("a key does not fit 32 bits".into()))
    }
}

/// Reads the key and name of every nation.
struct NationConsumer {
    key: usize,
    name: usize,
    nations: Vec<(i64, String)>,
}

impl RowGroupConsumer for NationConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let mut keys = vec![0i64; row_group.row_count()];
        DeltaReader::new(row_group.column(self.key)?)?.read(&mut keys);
        let names = ByteArrayChunk::read(row_group.column(self.name)?)?;
        for (key, name) in keys.into_iter().zip(names.iter()) {
            self.nations
                .push((key, String::from_utf8_lossy(name).into_owned()));
        }
        Ok(())
    }
}

/// The code of each supplier's nation, a byte under the supplier's key:
/// zero for a key with no supplier or a supplier of no known nation.
struct NationBySupplier(HugeWords);

impl NationBySupplier {
    fn new(largest_key: u32) -> Result<Self, Error> {
        Ok(Self(HugeWords::new(largest_key as usize / 8 + 1)?))
    }

    /// Puts `code`, which is not zero, under `supplier_key`. Fails for a
    /// key that has a code already.
    fn set(&self, supplier_key: u32, code: u8) -> Result<(), Error> {
        let code_before = self
            .0
            .as_bytes()
            .get(supplier_key as usize)
            .ok_or_else(|| Error::Unsupported("a key above its table's largest".into()))?
            .swap(code, Ordering::Relaxed);
        if code_before != 0 {
            return Err(Error::Unsupported("two suppliers share a key".into()));
        }
        Ok(())
    }

    /// The code under `supplier_key`; zero for a key past the largest.
    #[inline(always)]
    fn read(&self, supplier_key: u32) -> u8 {
        match self.0.as_bytes().get(supplier_key as usize) {
            Some(code) => code.load(Ordering::Relaxed),
            None => 0,
        }
    }

    #[inline(always)]
    fn prefetch(&self, supplier_key: u32) {
        prefetch_at(self.0.as_bytes(), supplier_key as usize);
    }
}

/// Notes the code of every supplier's nation under the supplier's key.
struct SupplierConsumer {
    key: usize,
    nation: usize,
    /// The key and code of each nation.
    nation_codes: Arc<Vec<(i64, u8)>>,
    nations: Arc<NationBySupplier>,
    keys: Vec<u32>,
    nation_indices: Vec<u8>,
}

impl RowGroupConsumer for SupplierConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        self.keys.resize(rows, 0);
        DeltaReader::new(row_group.column(self.key)?)?.read_u32(&mut self.keys);
        let nation_chunk = row_group.column(self.nation)?;
        let code_of_index: Vec<u8> = nation_chunk
            .read_i64_dictionary()?
            .iter()
            .map(|nation| {
                let known = self.nation_codes.iter().find(|(key, _)| key == nation);
                known.map_or(0, |(_, code)| *code)
            })
            .collect();
        self.nation_indices.resize(rows, 0);
        IndexReader::new(nation_chunk, 8)?.read(&mut self.nation_indices);
        for (key, nation_index) in self.keys.iter().zip(&self.nation_indices) {
            let code = *code_of_index
                .get(usize::from(*nation_index))
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            if code != 0 {
                self.nations.set(*key, code)?;
            }
        }
        Ok(())
    }
}

/// One bit per part key, set for a part whose name holds the word. Shared
/// by the workers.
struct PartSet {
    bits: HugeWords,
    /// Per word of the bits, in 32 bits: how many parts are in the words
    /// before it of its range of keys. Zero until the parts are counted.
    parts_before: HugeWords,
    /// Per range of keys, how many parts are in the ranges before it.
    range_bases: Vec<AtomicU32>,
}

impl PartSet {
    /// How many words of bits a range of keys has.
    const WORDS_PER_RANGE: usize = KEYS_PER_RANGE as usize / 64;

    fn new(largest_key: u32) -> Result<Self, Error> {
        let word_count = largest_key as usize / 64 + 1;
        Ok(Self {
            bits: HugeWords::new(word_count)?,
            parts_before: HugeWords::new(word_count.div_ceil(2))?,
            range_bases: (0..word_count.div_ceil(Self::WORDS_PER_RANGE))
                .map(|_| AtomicU32::new(0))
                .collect(),
        })
    }

    /// Fails for a key that is in the set already.
    fn insert(&self, part_key: u32) -> Result<(), Error> {
        let bit = 1 << (part_key % 64);
        let word_before = self
            .bits
            .as_slice()
            .get(part_key as usize / 64)
            .ok_or_else(|| Error::Unsupported("a key above its table's largest".into()))?
            .fetch_or(bit, Ordering::Relaxed);
        if word_before & bit != 0 {
            return Err(Error::Unsupported("two parts share a key".into()));
        }
        Ok(())
    }

    /// Counts the parts of the range of keys `range`, once every part is in
    /// the set.
    fn count_range(&self, range: usize) {
        let first_word = range * Self::WORDS_PER_RANGE;
        let words = self.bits.as_slice();
        let words = &words[first_word..(first_word + Self::WORDS_PER_RANGE).min(words.len())];
        let parts_before = &self.parts_before.as_halves()[first_word..];
        let mut parts_in_range = 0;
        for (word, parts_before) in words.iter().zip(parts_before) {
            parts_before.store(parts_in_range, Ordering::Relaxed);
            parts_in_range += word.load(Ordering::Relaxed).count_ones();
        }
        // Left where the range's base goes, until the ranges are placed.
        self.range_bases[range].store(parts_in_range, Ordering::Relaxed);
    }

    /// How many ranges of keys the set has.
    fn count_ranges(&self) -> usize {
        self.range_bases.len()
    }

    /// Places the ranges one after the other, once the parts of each are
    /// counted: a part's place among the set's can be asked for from then
    /// on. Returns how many parts there are.
    fn place_ranges(&self) -> Result<usize, Error> {
        let mut part_count = 0u64;
        for range_base in &self.range_bases {
            let parts_in_range = range_base.load(Ordering::Relaxed);
            range_base.store(part_count as u32, Ordering::Relaxed);
            part_count += u64::from(parts_in_range);
        }
        if part_count > u64::from(u32::MAX) {
            return Err(Error::Unsupported("too many parts".into()));
        }
        Ok(part_count as usize)
    }

    /// The place of `part_key`, which is in the set, among the set's parts
    /// in the order of their keys.
    #[inline(always)]
    fn find_place(&self, part_key: u32) -> u32 {
        let word = part_key as usize / 64;
        let bits_below =
            self.bits.as_slice()[word].load(Ordering::Relaxed) & ((1 << (part_key % 64)) - 1);
        self.range_bases[word / Self::WORDS_PER_RANGE].load(Ordering::Relaxed)
            + self.parts_before.as_halves()[word].load(Ordering::Relaxed)
            + bits_below.count_ones()
    }

    /// How many keys the set has a place for.
    fn count_keys(&self) -> usize {
        self.bits.as_slice().len() * 64
    }

    /// Whether `part_key` is in the set. A key past the largest is not.
    #[inline(always)]
    fn contains(&self, part_key: u32) -> bool {
        match self.bits.as_slice().get(part_key as usize / 64) {
            Some(word) => word.load(Ordering::Relaxed) >> (part_key % 64) & 1 != 0,
            None => false,
        }
    }

    /// Asks for the memory of `line_count` cache lines of the set from
    /// line `first_line`, and of the counts of parts before their words,
    /// ahead of their use.
    fn prefetch_lines(&self, first_line: usize, line_count: usize) {
        for line in first_line..first_line + line_count {
            prefetch_at(self.bits.as_slice(), 8 * line);
            // The counts for two lines of bits fill one line.
            if line % 2 == 0 {
                prefetch_at(self.parts_before.as_slice(), 4 * line);
            }
        }
    }

    /// Reads `entries`, the gathered keys of one row group in one range of
    /// the set, whose first key is `first_key`. Writes to the start of
    /// `kept`, which is longer than `entries`, the row above the part key
    /// of each one whose key is in the set, in their order. Returns how
    /// many.
    fn keep_members(&self, entries: &[AtomicU32], first_key: u32, kept: &mut [u64]) -> usize {
        let words = self.bits.as_slice();
        // Every entry is written where the next one kept goes, and stays
        // there when its key is in the set.
        let mut count = 0;
        let mut next_row = 0u32;
        for entry in entries {
            let entry = entry.load(Ordering::Relaxed);
            let rows_skipped = entry >> GatheredKeys::KEY_BITS;
            let is_key = rows_skipped != GatheredKeys::ROWS_SKIPPED_WITHOUT_KEY;
            let row = next_row + rows_skipped;
            next_row = row + u32::from(is_key);
            let part_key = first_key + (entry & (KEYS_PER_RANGE - 1));
            let word = match words.get(part_key as usize / 64) {
                Some(word) => word.load(Ordering::Relaxed),
                None => 0,
            };
            kept[count] = u64::from(row) << 32 | u64::from(part_key);
            count += (word >> (part_key % 64) & u64::from(is_key)) as usize;
        }
        count
    }
}

/// Counts the parts of the set, a range of keys at a time.
struct PartCounter {
    parts: Arc<PartSet>,
}

impl IndexConsumer for PartCounter {
    fn consume(&mut self, range: usize) -> Result<(), Error> {
        self.parts.count_range(range);
        Ok(())
    }
}

/// The part keys of the row groups a worker holds, gathered by range of
/// the set: what is asked of the set a range at a time.
///
/// A key is kept in 32 bits: its place in its range, and above it how many
/// rows lie between its row and the row of the key gathered before it in
/// the same range and row group.
struct GatheredKeys {
    /// Per range, room for the same number of entries of 32 bits.
    entries: HugeWords,
    /// Per range, where its next entry goes.
    cursors: Vec<RangeCursor>,
    /// Per row group gathered and range, where the range's next entry went
    /// before the row group's.
    starts: Vec<u32>,
    /// What a full range had no room for: the row group's place, the row
    /// and the part key.
    spilled: Vec<(usize, u32, u32)>,
}

/// Where the next entry of one range goes.
#[derive(Clone, Copy)]
struct RangeCursor {
    /// Its place among all the entries, and the place the range's room
    /// ends at.
    place: u32,
    end: u32,
    /// The row after the last one gathered of the row group being
    /// gathered.
    next_row: u32,
    /// The cache line of entries, counted from the first of all, that the
    /// zeroed ones end at.
    zeroed_end: u32,
}

impl GatheredKeys {
    /// How many bits of an entry tell a key's place in its range.
    const KEY_BITS: u32 = KEYS_PER_RANGE.trailing_zeros();

    /// Stands, where an entry tells how many rows were skipped, for an
    /// entry without a key that skips that many rows: the most the bits
    /// above a key's hold.
    const ROWS_SKIPPED_WITHOUT_KEY: u32 = (1 << (32 - Self::KEY_BITS)) - 1;

    /// How many entries of 32 bits a cache line holds.
    const ENTRIES_PER_LINE: usize = 16;

    /// Room for `entry_count` entries, shared evenly by `range_count`
    /// ranges.
    fn new(range_count: usize, entry_count: usize) -> Result<Self, Error> {
        let entries_per_range =
            (entry_count / range_count).next_multiple_of(Self::ENTRIES_PER_LINE);
        if u32::try_from(range_count * entries_per_range).is_err() {
            return Err(Error::Unsupported("too many part keys to gather".into()));
        }
        let mut gathered = Self {
            entries: HugeWords::new(range_count * entries_per_range / 2)?,
            cursors: (0..range_count)
                .map(|range| RangeCursor {
                    place: 0,
                    end: ((range + 1) * entries_per_range) as u32,
                    next_row: 0,
                    zeroed_end: 0,
                })
                .collect(),
            starts: Vec::new(),
            spilled: Vec::new(),
        };
        gathered.clear();
        Ok(gathered)
    }

    /// How many entries a range has room for.
    fn count_entries_per_range(&self) -> usize {
        self.cursors[0].end as usize
    }

    /// How many row groups were gathered.
    fn count_row_groups(&self) -> usize {
        self.starts.len() / self.cursors.len()
    }

    /// Starts gathering the keys of one more row group.
    fn start_row_group(&mut self) {
        for cursor in &mut self.cursors {
            cursor.next_row = 0;
            self.starts.push(cursor.place);
        }
    }

    /// Gathers `part_keys`, the keys of the rows from `first_row` of the
    /// row group being gathered.
    fn gather(&mut self, first_row: usize, part_keys: &[u32]) {
        // A range is written an entry now and then, to memory that is not
        // at hand. The cache lines these keys will mostly fill are zeroed
        // first, which does not read them: an entry is then written without
        // waiting for its line.
        let lines_ahead = part_keys.len() / self.cursors.len() / Self::ENTRIES_PER_LINE + 3;
        for cursor in &mut self.cursors {
            let first_unwritten = (cursor.place as usize).div_ceil(Self::ENTRIES_PER_LINE);
            let zeroed_end =
                (first_unwritten + lines_ahead).min(cursor.end as usize / Self::ENTRIES_PER_LINE);
            for line in first_unwritten.max(cursor.zeroed_end as usize)..zeroed_end {
                self.entries.zero_line(8 * line);
            }
            cursor.zeroed_end = cursor.zeroed_end.max(zeroed_end as u32);
        }
        let row_group = self.count_row_groups() - 1;
        let entries = self.entries.as_halves();
        let cursors = &mut self.cursors[..];
        for (row, part_key) in (first_row as u32..).zip(part_keys) {
            let range = (part_key / KEYS_PER_RANGE) as usize;
            // A key past the set's largest is of no part in it.
            let Some(cursor) = cursors.get_mut(range) else {
                continue;
            };
            let rows_skipped = row - cursor.next_row;
            if rows_skipped >= Self::ROWS_SKIPPED_WITHOUT_KEY || cursor.place == cursor.end {
                Self::gather_far_or_full(
                    entries,
                    cursor,
                    &mut self.spilled,
                    (row_group, row, *part_key),
                );
                continue;
            }
            entries[cursor.place as usize].store(
                rows_skipped << Self::KEY_BITS | part_key % KEYS_PER_RANGE,
                Ordering::Relaxed,
            );
            cursor.place += 1;
            cursor.next_row = row + 1;
        }
    }

    /// Gathers the key of one row that comes so many rows after its
    /// range's last that entries without a key go before it, or whose
    /// range is full. A key there is no room for is set aside.
    #[inline(never)]
    fn gather_far_or_full(
        entries: &[AtomicU32],
        cursor: &mut RangeCursor,
        spilled: &mut Vec<(usize, u32, u32)>,
        (row_group, row, part_key): (usize, u32, u32),
    ) {
        let mut rows_skipped = row - cursor.next_row;
        let entries_without_key = rows_skipped / Self::ROWS_SKIPPED_WITHOUT_KEY;
        if cursor.place + entries_without_key >= cursor.end {
            // The row left out is skipped by the range's next entry, like
            // the rows of other ranges.
            spilled.push((row_group, row, part_key));
            return;
        }
        for _ in 0..entries_without_key {
            entries[cursor.place as usize].store(
                Self::ROWS_SKIPPED_WITHOUT_KEY << Self::KEY_BITS,
                Ordering::Relaxed,
            );
            cursor.place += 1;
            rows_skipped -= Self::ROWS_SKIPPED_WITHOUT_KEY;
        }
        entries[cursor.place as usize].store(
            rows_skipped << Self::KEY_BITS | part_key % KEYS_PER_RANGE,
            Ordering::Relaxed,
        );
        cursor.place += 1;
        cursor.next_row = row + 1;
    }

    /// The entries of `range` that are of the row group gathered at
    /// `row_group`.
    fn read_entries(&self, range: usize, row_group: usize) -> &[AtomicU32] {
        let range_count = self.cursors.len();
        let from = self.starts[row_group * range_count + range];
        let to = match self.starts.get((row_group + 1) * range_count + range) {
            Some(next_start) => *next_start,
            None => self.cursors[range].place,
        };
        &self.entries.as_halves()[from as usize..to as usize]
    }

    /// Forgets everything gathered.
    fn clear(&mut self) {
        let entries_per_range = self.count_entries_per_range();
        for (range, cursor) in self.cursors.iter_mut().enumerate() {
            cursor.place = (range * entries_per_range) as u32;
            cursor.zeroed_end = cursor.place / Self::ENTRIES_PER_LINE as u32;
        }
        self.starts.clear();
        self.spilled.clear();
    }
}

/// Puts the parts whose name holds a word in the set.
struct PartConsumer {
    key: usize,
    name: usize,
    word: Arc<str>,
    parts: Arc<PartSet>,
    keys: Vec<u32>,
    rows_with_word: Vec<usize>,
}

impl RowGroupConsumer for PartConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        self.rows_with_word.clear();
        ByteArrayChunk::find_rows_holding(
            row_group.column(self.name)?,
            &[self.word.as_bytes()],
            &mut self.rows_with_word,
        )?;
        if self.rows_with_word.is_empty() {
            return Ok(());
        }
        self.keys.resize(row_group.row_count(), 0);
        DeltaReader::new(row_group.column(self.key)?)?.read_u32(&mut self.keys);
        for row in &self.rows_with_word {
            self.parts.insert(self.keys[*row])?;
        }
        Ok(())
    }
}

/// What the suppliers ask for each part in the set, with the code of each
/// supplier's nation: a cache line a part, at the part's place among the
/// set's parts. Shared by the workers.
///
/// Offers are stored by part, so those of one row group are put in lines
/// next to one another, in memory that is at hand; and a line item finds
/// its offer in the one line of its part.
struct OffersByPart {
    /// Four slots a line, two words a slot. The first word holds the code
    /// of the supplier's nation above the supplier's key and is zero for a
    /// free slot; the second the cost.
    slots: HugeWords,
    /// The offers of a part beyond those its line holds, as they are put
    /// in: the part's place above the supplier's key, and the nation's code
    /// above the cost.
    spilling: Mutex<Vec<(u64, u64)>>,
    /// The same, in the order of the places and keys, once every offer is
    /// put in.
    spilled: Vec<(u64, u64)>,
}

impl OffersByPart {
    /// How many slots a cache line holds.
    const SLOTS_PER_LINE: usize = 4;

    /// A table for the offers of `part_count` parts.
    fn new(part_count: usize) -> Result<Self, Error> {
        Ok(Self {
            slots: HugeWords::new(2 * Self::SLOTS_PER_LINE * part_count)?,
            spilling: Mutex::new(Vec::new()),
            spilled: Vec::new(),
        })
    }

    /// The cost and the nation's code as one word, which is never zero for
    /// a code above zero.
    #[inline(always)]
    fn join_offer(cost: u32, nation_code: u8) -> u64 {
        u64::from(nation_code) << 32 | u64::from(cost)
    }

    /// Puts in what the supplier `supplier_key`, of the nation with the
    /// code `nation_code`, which is not zero, asks for the part at `place`.
    /// Fails for a supplier that offers the part already.
    fn insert(
        &self,
        place: u32,
        supplier_key: u32,
        cost: u32,
        nation_code: u8,
    ) -> Result<(), Error> {
        let words = self.slots.as_slice();
        let first_word = 2 * Self::SLOTS_PER_LINE * place as usize;
        let supplier_word = u64::from(nation_code) << 32 | u64::from(supplier_key);
        for slot in words[first_word..first_word + 2 * Self::SLOTS_PER_LINE].chunks_exact(2) {
            match slot[0].compare_exchange(0, supplier_word, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => {
                    slot[1].store(u64::from(cost), Ordering::Relaxed);
                    return Ok(());
                }
                Err(word_there) if word_there as u32 == supplier_key => {
                    return Err(Error::Unsupported("a supplier offers a part twice".into()));
                }
                Err(_) => {}
            }
        }
        self.spilling
            .lock()
            .expect("no holder of the lock panics")
            .push((
                u64::from(place) << 32 | u64::from(supplier_key),
                Self::join_offer(cost, nation_code),
            ));
        Ok(())
    }

    /// Readies the table for reading, once every offer is put in. Fails for
    /// a supplier that offers a part twice.
    fn finish_inserting(&mut self) -> Result<(), Error> {
        let spilling = self
            .spilling
            .get_mut()
            .expect("no holder of the lock panics");
        self.spilled = std::mem::take(spilling);
        self.spilled.sort_unstable();
        if self.spilled.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(Error::Unsupported("a supplier offers a part twice".into()));
        }
        Ok(())
    }

    /// What the supplier `supplier_key` asks for the part at `place`, under
    /// the code of the supplier's nation: zero when it offers none.
    #[inline(always)]
    fn read(&self, place: u32, supplier_key: u32) -> u64 {
        let first_word = 2 * Self::SLOTS_PER_LINE * place as usize;
        let line = &self.slots.as_slice()[first_word..first_word + 2 * Self::SLOTS_PER_LINE];
        // A line's slots are all looked at, whichever holds the supplier:
        // nothing is guessed about where it is.
        let mut offer = 0;
        let mut is_line_full = true;
        for slot in line.chunks_exact(2) {
            let supplier_word = slot[0].load(Ordering::Relaxed);
            if supplier_word as u32 == supplier_key && supplier_word != 0 {
                offer = (supplier_word >> 32) << 32 | slot[1].load(Ordering::Relaxed);
            }
            is_line_full &= supplier_word != 0;
        }
        if offer == 0 && is_line_full && !self.spilled.is_empty() {
            let keys = u64::from(place) << 32 | u64::from(supplier_key);
            if let Ok(found) = self.spilled.binary_search_by_key(&keys, |(keys, _)| *keys) {
                offer = self.spilled[found].1;
            }
        }
        offer
    }

    /// Asks for the memory of the line of the part at `place`, ahead of a
    /// read.
    #[inline(always)]
    fn prefetch(&self, place: u32) {
        prefetch_at(
            self.slots.as_slice(),
            2 * Self::SLOTS_PER_LINE * place as usize,
        );
    }
}

/// Puts in the table the offers for the parts in the set, by suppliers of a
/// known nation.
struct OfferConsumer {
    part_key: usize,
    supplier_key: usize,
    cost: usize,
    parts: Arc<PartSet>,
    nations: Arc<NationBySupplier>,
    offers: Arc<OffersByPart>,
    part_keys: Vec<u32>,
    rows: Vec<usize>,
    supplier_keys: Vec<u32>,
    costs: Vec<u32>,
}

impl RowGroupConsumer for OfferConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let (lowest_part, highest_part) = row_group.read_integer_bounds(self.part_key)?;
        let (lowest_supplier, highest_supplier) =
            row_group.read_integer_bounds(self.supplier_key)?;
        let (lowest_cost, highest_cost) = row_group.read_integer_bounds(self.cost)?;
        // A part key of zero would look like a free slot of the table.
        if lowest_part < 1
            || lowest_supplier < 0
            || lowest_cost < 0
            || highest_part.max(highest_supplier).max(highest_cost) > i64::from(u32::MAX)
        {
            return Err(Error::Unsupported(
                "an offer's keys or cost do not fit 32 bits".into(),
            ));
        }
        self.part_keys.resize(row_group.row_count(), 0);
        DeltaReader::new(row_group.column(self.part_key)?)?.read_u32(&mut self.part_keys);
        // Every row is written where the next one kept goes, and stays
        // there when its part is in the set.
        self.rows.clear();
        for (row, part_key) in self.part_keys.iter().enumerate() {
            if self.parts.contains(*part_key) {
                self.rows.push(row);
            }
        }
        if self.rows.is_empty() {
            return Ok(());
        }
        self.supplier_keys.clear();
        DeltaReader::new(row_group.column(self.supplier_key)?)?
            .read_u32_rows(&self.rows, &mut self.supplier_keys);
        self.costs.clear();
        DeltaReader::new(row_group.column(self.cost)?)?.read_u32_rows(&self.rows, &mut self.costs);
        for (place, ((row, supplier_key), cost)) in self
            .rows
            .iter()
            .zip(&self.supplier_keys)
            .zip(&self.costs)
            .enumerate()
        {
            if let Some(key_ahead) = self.supplier_keys.get(place + LOOKUPS_AHEAD) {
                self.nations.prefetch(*key_ahead);
            }
            let nation_code = self.nations.read(*supplier_key);
            if nation_code != 0 {
                let place = self.parts.find_place(self.part_keys[*row]);
                self.offers
                    .insert(place, *supplier_key, *cost, nation_code)?;
            }
        }
        Ok(())
    }
}

/// The years the orders are of, each with a code from one up, given as
/// they are met. Shared by the workers.
struct YearCodes([AtomicI32; MAX_YEARS]);

impl YearCodes {
    /// Stands for a code no year has yet.
    const NO_YEAR: i32 = i32::MIN;

    fn new() -> Self {
        Self(std::array::from_fn(|_| AtomicI32::new(Self::NO_YEAR)))
    }

    /// The year the day `days` after 1970-01-01 is of, in the proleptic
    /// Gregorian calendar.
    fn find_year_of_day(days: i32) -> i32 {
        let day = i64::from(days) + 719_468;
        let era = day.div_euclid(146_097);
        let day_of_era = day.rem_euclid(146_097);
        let year_of_era =
            (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
        let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
        // Counted from March: the year's last two months are January and
        // February of the next.
        let month_from_march = (5 * day_of_year + 2) / 153;
        (era * 400 + year_of_era + i64::from(month_from_march >= 10)) as i32
    }

    /// The code of `year`, which is given the next free one when it has
    /// none. Fails once more years are met than there are codes.
    fn find_code(&self, year: i32) -> Result<u8, Error> {
        for (place, slot) in self.0.iter().enumerate() {
            // A code that is taken is only read: the workers ask for the
            // same few years all the time, and would wait for one another
            // to write.
            let mut year_there = slot.load(Ordering::Relaxed);
            if year_there == Self::NO_YEAR {
                year_there = match slot.compare_exchange(
                    Self::NO_YEAR,
                    year,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => year,
                    Err(year_there) => year_there,
                };
            }
            if year_there == year {
                return Ok(place as u8 + 1);
            }
        }
        Err(Error::Unsupported(format!(
            "orders of more than {MAX_YEARS} years"
        )))
    }

    /// The day the year `year` starts with, counted from 1970-01-01.
    fn find_first_day(year: i32) -> i32 {
        // Counted from March, a year's January is of the year before.
        let year = i64::from(year) - 1;
        let year_of_era = year.rem_euclid(400);
        let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + 306;
        (year.div_euclid(400) * 146_097 + day_of_era - 719_468) as i32
    }

    /// Writes to the start of `codes` the code of the year of each of
    /// `days`, counted from 1970-01-01. Fails for days of more years than
    /// there are codes.
    fn find_codes(&self, days: &[i32], codes: &mut [u8]) -> Result<(), Error> {
        let (Some(first_day), Some(last_day)) = (days.iter().min(), days.iter().max()) else {
            return Ok(());
        };
        let first_year = Self::find_year_of_day(*first_day);
        let later_year_count = (Self::find_year_of_day(*last_day) - first_year) as usize;
        if later_year_count >= MAX_YEARS {
            return Err(Error::Unsupported(format!(
                "orders of more than {MAX_YEARS} years"
            )));
        }
        // The days are of few years: a day's year is told by how many of
        // the years after the first have started by it.
        let mut year_codes = [0; MAX_YEARS];
        let mut later_year_starts = [i32::MAX; MAX_YEARS];
        for (place, year) in (first_year..).take(later_year_count + 1).enumerate() {
            year_codes[place] = self.find_code(year)?;
            if place > 0 {
                later_year_starts[place - 1] = Self::find_first_day(year);
            }
        }
        let later_year_starts = &later_year_starts[..later_year_count];
        for (code, day) in codes.iter_mut().zip(days) {
            let later_years_started = later_year_starts
                .iter()
                .filter(|start| *start <= day)
                .count();
            *code = year_codes[later_years_started];
        }
        Ok(())
    }

    /// The year with the code `code`, if one was given it.
    fn read_year(&self, code: usize) -> Option<i32> {
        let year = self.0.get(code.checked_sub(1)?)?.load(Ordering::Relaxed);
        (year != Self::NO_YEAR).then_some(year)
    }
}

/// The code of each order's year, four bits under the order's key: zero for
/// a key with no order. Shared by the workers.
struct YearByOrder {
    /// Sixteen keys a word: the code of key `key` is the four bits from bit
    /// `4 * (key % 16)` of word `key / 16`.
    codes: HugeWords,
    years: YearCodes,
}

impl YearByOrder {
    fn new(largest_key: i64) -> Result<Self, Error> {
        Ok(Self {
            codes: HugeWords::new(largest_key as usize / 16 + 1)?,
            years: YearCodes::new(),
        })
    }

    /// Adds `codes` to word `word`: the codes of keys that had none.
    #[inline(always)]
    fn add_codes(&self, word: usize, codes: u64) {
        self.codes.as_slice()[word].fetch_or(codes, Ordering::Relaxed);
    }

    /// The code under `order_key`; zero for a key past the largest.
    #[inline(always)]
    fn read(&self, order_key: u64) -> u8 {
        match self.codes.as_slice().get((order_key / 16) as usize) {
            Some(word) => (word.load(Ordering::Relaxed) >> (4 * (order_key % 16))) as u8 & 15,
            None => 0,
        }
    }
}

/// Notes the year of every order under the order's key.
struct OrderConsumer {
    key: usize,
    date: usize,
    years: Arc<YearByOrder>,
    /// The lowest and highest key of every row group read.
    key_ranges: Vec<(i64, i64)>,
    keys: Vec<u32>,
    date_indices: Vec<u16>,
    /// The year's code of each index sixteen bits hold: zero past the
    /// dictionary, which holds `coded_len` dates.
    code_of_index: Vec<u8>,
    coded_len: usize,
}

impl RowGroupConsumer for OrderConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        if rows == 0 {
            return Ok(());
        }
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.key)?;
        if lowest_key < 0 || highest_key - lowest_key > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a row group's order keys span more than 32 bits".into(),
            ));
        }
        if (highest_key / 16) as usize >= self.years.codes.as_slice().len() {
            return Err(Error::Unsupported("a key above its table's largest".into()));
        }
        self.keys.resize(rows, 0);
        DeltaReader::new(row_group.column(self.key)?)?.read_u32(&mut self.keys);

        let date_chunk = row_group.column(self.date)?;
        let dates = date_chunk.read_i32_dictionary()?;
        if dates.len() > 1 << 16 {
            return Err(Error::Unsupported(
                "a row group of orders on too many days".into(),
            ));
        }
        // An index past the dictionary keeps a code of zero: the codes of
        // the last row group's dictionary that this one's does not reach
        // are taken back.
        self.code_of_index.resize(1 << 16, 0);
        let coded_end = self.coded_len.max(dates.len());
        self.code_of_index[dates.len()..coded_end].fill(0);
        self.coded_len = dates.len();
        self.years
            .years
            .find_codes(&dates, &mut self.code_of_index)?;
        self.date_indices.resize(rows, 0);
        IndexReader::new(date_chunk, 16)?.read(&mut self.date_indices);

        // The keys go up, so the codes of the keys of one word are brought
        // together before the word is touched.
        let lowest_bits = lowest_key as u32;
        let mut word = lowest_key as usize / 16;
        let mut codes = 0u64;
        let mut every_code = u8::MAX;
        let mut distance_before = None;
        let mut are_keys_ascending = true;
        for (key_bits, date_index) in self.keys.iter().zip(&self.date_indices) {
            // The keys are read as their low 32 bits: how far a key is from
            // the lowest tells it whole.
            let distance = key_bits.wrapping_sub(lowest_bits);
            are_keys_ascending &= distance_before < Some(distance);
            distance_before = Some(distance);
            let key = lowest_key as u64 + u64::from(distance);
            let code = self.code_of_index[usize::from(*date_index)];
            every_code = every_code.min(code);
            let key_word = (key / 16) as usize;
            if key_word != word {
                prefetch_to_write_at(self.years.codes.as_slice(), key_word + WORDS_AHEAD);
                self.years.add_codes(word, codes);
                codes = 0;
                word = key_word;
            }
            codes |= u64::from(code) << (4 * (key % 16));
        }
        if !are_keys_ascending
            || lowest_key as u64 + u64::from(distance_before.unwrap_or(0)) != highest_key as u64
        {
            return Err(Error::Unsupported(
                "orders are not stored by key, one a key".into(),
            ));
        }
        if every_code == 0 {
            return Err(Error::Unsupported(
                "an index points past its dictionary".into(),
            ));
        }
        self.years.add_codes(word, codes);
        self.key_ranges.push((lowest_key, highest_key));
        Ok(())
    }
}

/// How many part keys one range of the set covers: few enough that a
/// range's bits stay in a processor's own cache while they are asked.
const KEYS_PER_RANGE: u32 = 1 << 19;

/// How many row groups a worker takes before it reads them.
const ROW_GROUPS_TOGETHER: usize = 64;

/// How many entries a worker has room for: those of the row groups it
/// takes together when they are of the usual size, and a quarter more for
/// the ranges that get more keys than others.
const ENTRIES_TOGETHER: usize = ROW_GROUPS_TOGETHER * (1 << 17) * 5 / 4;

/// How many part keys are decoded and then gathered at a time: whole
/// miniblocks of delta-packed values, few enough to stay at hand.
const KEYS_PER_GATHERING: usize = 8192;

/// How many rows a row group may hold for its rows to be counted in 32
/// bits with room to spare.
const MAX_ROWS: usize = 1 << 30;

/// Adds up, per nation and year, the profit of the line items of the parts
/// in the set.
///
/// The set is larger than a processor's own cache and the part keys are in
/// no order, so asking it of each key as it is read would wait for memory
/// once a key. The keys of several row groups are instead gathered by range
/// of the set, each with the place of its row, and a range is asked all its
/// keys at once. The row groups are kept until then, and their other
/// columns read for the rows whose part is in the set.
struct LineItemConsumer {
    order_key: usize,
    part_key: usize,
    supplier_key: usize,
    price: usize,
    discount: usize,
    quantity: usize,
    /// One, in the discount's smallest units.
    whole_share: i64,
    parts: Arc<PartSet>,
    offers: Arc<OffersByPart>,
    years: Arc<YearByOrder>,
    /// By sixteen times the nation's code plus the year's: the profit, in
    /// the smallest units of a price times those of a discount, and how
    /// many line items it is from.
    profits: Vec<i128>,
    line_counts: Vec<u64>,
    /// What went wrong reading the last row groups, which nothing waits
    /// for the result of.
    refusal: Option<String>,
    /// The row groups taken and not read yet.
    held: Vec<RowGroupPages>,
    /// The part keys of the held row groups: made when the first row group
    /// is taken.
    gathered: Option<GatheredKeys>,
    /// How many ranges the set has.
    range_count: usize,
    /// Of the held row groups' keys in one range, the row above the part
    /// key of each one in the set, a row group after another, in a buffer
    /// one longer than a range has room for; and where each row group's
    /// end.
    members: Vec<u64>,
    member_ends: Vec<usize>,
    /// Per held row group, the row of each line item whose part is in the
    /// set, above the part's place among the set's.
    kept: Vec<Vec<u64>>,
    part_keys: Vec<u32>,
    /// A bit per row of a row group, set for the rows kept, and how many
    /// are set before each word.
    row_marks: Vec<u64>,
    marks_before: Vec<u32>,
    /// The rows kept of one row group, in ascending order, and the places
    /// of their parts among the set's.
    rows: Vec<usize>,
    row_part_places: Vec<u32>,
    supplier_keys: Vec<u32>,
    /// The joined offer of each such row: zero for a row without one.
    row_offers: Vec<u64>,
    prices: Vec<u32>,
    discount_indices: Vec<u8>,
    quantity_indices: Vec<u8>,
    order_key_bits: Vec<u32>,
}

impl RowGroupConsumer for LineItemConsumer {
    fn consume(&mut self, _row_group: &RowGroupPages) -> Result<(), Error> {
        unreachable!("the row groups are taken whole")
    }

    fn consume_owned(&mut self, row_group: RowGroupPages) -> Result<(), Error> {
        let row_count = row_group.row_count();
        if row_count == 0 {
            return Ok(());
        }
        if row_count > MAX_ROWS {
            return Err(Error::Unsupported("a row group of too many rows".into()));
        }
        let (lowest_part, highest_part) = row_group.read_integer_bounds(self.part_key)?;
        if lowest_part < 0 || highest_part > i64::from(u32::MAX) {
            return Err(Error::Unsupported("a part key does not fit 32 bits".into()));
        }
        let gathered = match &mut self.gathered {
            Some(gathered) => gathered,
            none => none.insert(GatheredKeys::new(self.range_count, ENTRIES_TOGETHER)?),
        };
        gathered.start_row_group();
        // The keys are gathered as they are decoded, a few at a time, so
        // that they are at hand for it.
        let mut part_keys = DeltaReader::new(row_group.column(self.part_key)?)?;
        self.part_keys.resize(KEYS_PER_GATHERING, 0);
        for first_row in (0..row_count).step_by(KEYS_PER_GATHERING) {
            let keys = &mut self.part_keys[..KEYS_PER_GATHERING.min(row_count - first_row)];
            part_keys.read_u32(keys);
            gathered.gather(first_row, keys);
        }
        self.held.push(row_group);
        let is_out_of_room = !gathered.spilled.is_empty();
        if self.held.len() == ROW_GROUPS_TOGETHER || is_out_of_room {
            self.read_held()?;
        }
        Ok(())
    }

    fn finish(&mut self) {
        if let Err(error) = self.read_held() {
            self.refusal = Some(error.to_string());
        }
    }
}

impl LineItemConsumer {
    /// Asks the set the part keys gathered, and adds up the line items of
    /// the held row groups whose part is in it.
    fn read_held(&mut self) -> Result<(), Error> {
        self.kept.resize_with(self.held.len(), Vec::new);
        let Some(gathered) = &mut self.gathered else {
            return Ok(());
        };
        if self.members.len() <= gathered.count_entries_per_range() {
            self.members
                .resize(gathered.count_entries_per_range() + 1, 0);
        }
        // A range's bits are asked for while the range before it is
        // asked its keys, a part of them per row group.
        let lines_per_range = KEYS_PER_RANGE as usize / 512;
        let lines_per_row_group = lines_per_range.div_ceil(self.kept.len().max(1));
        self.parts.prefetch_lines(0, lines_per_range);
        for range in 0..self.range_count {
            let first_key = range as u32 * KEYS_PER_RANGE;
            // The range's members of every row group, one row group after
            // another.
            let mut member_count = 0;
            self.member_ends.clear();
            for row_group in 0..self.kept.len() {
                self.parts.prefetch_lines(
                    (range + 1) * lines_per_range + row_group * lines_per_row_group,
                    lines_per_row_group,
                );
                member_count += self.parts.keep_members(
                    gathered.read_entries(range, row_group),
                    first_key,
                    &mut self.members[member_count..],
                );
                self.member_ends.push(member_count);
            }
            // The range's bits are at hand: the parts' places are told from
            // them now, all together.
            for member in &mut self.members[..member_count] {
                *member = *member & !u64::from(u32::MAX)
                    | u64::from(self.parts.find_place(*member as u32));
            }
            let mut first_member = 0;
            for (kept, member_end) in self.kept.iter_mut().zip(&self.member_ends) {
                kept.extend_from_slice(&self.members[first_member..*member_end]);
                first_member = *member_end;
            }
        }
        for (row_group, row, part_key) in &gathered.spilled {
            if self.parts.contains(*part_key) {
                let place = self.parts.find_place(*part_key);
                self.kept[*row_group].push(u64::from(*row) << 32 | u64::from(place));
            }
        }
        gathered.clear();
        let held = std::mem::take(&mut self.held);
        for (place, row_group) in held.iter().enumerate() {
            self.read_kept_rows(place, row_group)?;
        }
        Ok(())
    }

    /// Adds up the rows kept of the row group at `place` of those held.
    fn read_kept_rows(&mut self, place: usize, row_group: &RowGroupPages) -> Result<(), Error> {
        let kept = std::mem::take(&mut self.kept[place]);
        let row_count = row_group.row_count();
        // The entries kept come a range of the set after another: a row's
        // place among them in row order is how many rows kept lie before
        // it.
        self.row_marks.clear();
        self.row_marks.resize(row_count.div_ceil(64), 0);
        for entry in &kept {
            let row = (entry >> 32) as usize;
            self.row_marks[row / 64] |= 1 << (row % 64);
        }
        self.marks_before.clear();
        let mut marks_so_far = 0;
        for marks in &self.row_marks {
            self.marks_before.push(marks_so_far);
            marks_so_far += marks.count_ones();
        }
        self.rows.resize(kept.len(), 0);
        self.row_part_places.resize(kept.len(), 0);
        for entry in &kept {
            let row = (entry >> 32) as usize;
            let marks_below = self.row_marks[row / 64] & ((1 << (row % 64)) - 1);
            let place_in_rows = (self.marks_before[row / 64] + marks_below.count_ones()) as usize;
            self.rows[place_in_rows] = row;
            self.row_part_places[place_in_rows] = *entry as u32;
        }
        let kept_count = kept.len();
        let mut kept = kept;
        kept.clear();
        self.kept[place] = kept;
        if kept_count == 0 {
            return Ok(());
        }
        let rows = &self.rows[..];

        let (lowest_supplier, highest_supplier) =
            row_group.read_integer_bounds(self.supplier_key)?;
        if lowest_supplier < 0 || highest_supplier > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a supplier key does not fit 32 bits".into(),
            ));
        }
        self.supplier_keys.clear();
        DeltaReader::new(row_group.column(self.supplier_key)?)?
            .read_u32_rows(rows, &mut self.supplier_keys);
        self.row_offers.clear();
        for (place, (part_place, supplier_key)) in self
            .row_part_places
            .iter()
            .zip(&self.supplier_keys)
            .enumerate()
        {
            if let Some(place_ahead) = self.row_part_places.get(place + LOOKUPS_AHEAD) {
                self.offers.prefetch(*place_ahead);
            }
            self.row_offers
                .push(self.offers.read(*part_place, *supplier_key));
        }

        let (lowest_price, highest_price) = row_group.read_integer_bounds(self.price)?;
        if lowest_price < 0 || highest_price > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a price is negative or does not fit 32 bits".into(),
            ));
        }
        self.prices.clear();
        DeltaReader::new(row_group.column(self.price)?)?.read_u32_rows(rows, &mut self.prices);

        let discount_chunk = row_group.column(self.discount)?;
        let kept_shares: Vec<i64> = discount_chunk
            .read_i64_dictionary()?
            .iter()
            .map(|discount| self.whole_share - discount)
            .collect();
        self.discount_indices.resize(row_count, 0);
        IndexReader::new(discount_chunk, 8)?.read(&mut self.discount_indices);
        let quantity_chunk = row_group.column(self.quantity)?;
        let quantities = quantity_chunk.read_i64_dictionary()?;
        self.quantity_indices.resize(row_count, 0);
        IndexReader::new(quantity_chunk, 8)?.read(&mut self.quantity_indices);

        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.order_key)?;
        if lowest_key < 0 || highest_key - lowest_key > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a row group's order keys span more than 32 bits".into(),
            ));
        }
        self.order_key_bits.clear();
        DeltaReader::new(row_group.column(self.order_key)?)?
            .read_u32_rows(rows, &mut self.order_key_bits);

        let past_dictionary = || Error::Unsupported("an index points past its dictionary".into());
        for place in 0..kept_count {
            let offer = self.row_offers[place];
            let (cost, nation_code) = (offer as u32, (offer >> 32) as usize);
            // The keys are read as their low 32 bits: how far a key is from
            // the lowest tells it whole.
            let key_distance = self.order_key_bits[place].wrapping_sub(lowest_key as u32);
            let year_code = self.years.read(lowest_key as u64 + u64::from(key_distance));
            let kept_share = kept_shares
                .get(usize::from(self.discount_indices[rows[place]]))
                .ok_or_else(past_dictionary)?;
            let quantity = quantities
                .get(usize::from(self.quantity_indices[rows[place]]))
                .ok_or_else(past_dictionary)?;
            let profit = i128::from(self.prices[place]) * i128::from(*kept_share)
                - i128::from(cost) * i128::from(*quantity);
            // A line item without an offer or an order has a code of zero,
            // and is added where nothing is read from.
            let group = 16 * nation_code + usize::from(year_code);
            self.profits[group] += profit;
            self.line_counts[group] += 1;
        }
        Ok(())
    }
}

/// The statement's constants: the one a discount is taken from, and the
/// pattern a part's name is matched with, a word between two `%`.
pub fn run(context: &QueryContext<'_>, literals: &Literals) -> Result<RecordBatch, Error> {
    literals.expect(0, "1")?;
    let word: Arc<str> = literals
        .read_text(1)
        .strip_prefix('%')
        .and_then(|rest| rest.strip_suffix('%'))
        .filter(|word| !word.is_empty() && !word.contains(['%', '_', '\\']))
        .map(Arc::from)
        .ok_or_else(|| Error::Unsupported("the pattern is not one word between two %".into()))?;

    let nations = context.load_table("nation")?;
    let nation_key = context.find_column(&nations, "n_nationkey")?;
    let nation_name = context.find_column(&nations, "n_name")?;
    let mut nations: Vec<(i64, String)> = scan_row_groups(
        context.dispatcher,
        &nations,
        &[nation_key, nation_name],
        || NationConsumer {
            key: nation_key,
            name: nation_name,
            nations: Vec::new(),
        },
    )?
    .into_iter()
    .flat_map(|consumer| consumer.nations)
    .collect();
    // A code is a nation's place here, plus one: zero is no nation. The
    // rows are grouped by name, so a name is one nation's.
    nations.sort_unstable_by(|one, other| one.1.cmp(&other.1));
    if nations.len() > usize::from(u8::MAX) {
        return Err(Error::Unsupported("too many nations".into()));
    }
    if nations.windows(2).any(|pair| pair[0].1 == pair[1].1) {
        return Err(Error::Unsupported("two nations share a name".into()));
    }
    let nation_codes: Vec<(i64, u8)> = nations
        .iter()
        .enumerate()
        .map(|(place, (key, _))| (*key, place as u8 + 1))
        .collect();
    let mut nation_keys: Vec<i64> = nation_codes.iter().map(|(key, _)| *key).collect();
    nation_keys.sort_unstable();
    if nation_keys.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(Error::Unsupported("two nations share a key".into()));
    }
    let nation_codes = Arc::new(nation_codes);

    let (parts, offers, years, line_items) = std::thread::scope(|scope| {
        // The orders have nothing to wait for: they are read beside the
        // rest.
        let years = scope.spawn(|| -> Result<Arc<YearByOrder>, Error> {
            let orders = KeyColumn::list(context, "orders", "o_orderkey")?;
            let date = context.find_column(&orders.table, "o_orderdate")?;
            let years = Arc::new(YearByOrder::new(orders.largest_key)?);
            let consumers = scan_row_groups(
                context.dispatcher,
                &orders.table,
                &[orders.column, date],
                || OrderConsumer {
                    key: orders.column,
                    date,
                    years: Arc::clone(&years),
                    key_ranges: Vec::new(),
                    keys: Vec::new(),
                    date_indices: Vec::new(),
                    code_of_index: Vec::new(),
                    coded_len: 0,
                },
            )?;
            // A row group's keys go up: with row groups that share no key,
            // no two orders do.
            let mut key_ranges: Vec<(i64, i64)> = consumers
                .into_iter()
                .flat_map(|consumer| consumer.key_ranges)
                .collect();
            key_ranges.sort_unstable();
            if key_ranges.windows(2).any(|pair| pair[0].1 >= pair[1].0) {
                return Err(Error::Unsupported(
                    "two row groups of orders overlap in their keys".into(),
                ));
            }
            Ok(years)
        });
        let supplier_nations = scope.spawn(|| -> Result<Arc<NationBySupplier>, Error> {
            let suppliers = KeyColumn::list(context, "supplier", "s_suppkey")?;
            let nation = context.find_column(&suppliers.table, "s_nationkey")?;
            let supplier_nations =
                Arc::new(NationBySupplier::new(suppliers.read_largest_as_u32()?)?);
            scan_row_groups(
                context.dispatcher,
                &suppliers.table,
                &[suppliers.column, nation],
                || SupplierConsumer {
                    key: suppliers.column,
                    nation,
                    nation_codes: Arc::clone(&nation_codes),
                    nations: Arc::clone(&supplier_nations),
                    keys: Vec::new(),
                    nation_indices: Vec::new(),
                },
            )?;
            Ok(supplier_nations)
        });

        let part_keys = KeyColumn::list(context, "part", "p_partkey")?;
        let part_name = context.find_column(&part_keys.table, "p_name")?;
        let parts = Arc::new(PartSet::new(part_keys.read_largest_as_u32()?)?);
        scan_row_groups(
            context.dispatcher,
            &part_keys.table,
            &[part_keys.column, part_name],
            || PartConsumer {
                key: part_keys.column,
                name: part_name,
                word: Arc::clone(&word),
                parts: Arc::clone(&parts),
                keys: Vec::new(),
                rows_with_word: Vec::new(),
            },
        )?;
        consume_indices(context.dispatcher, parts.count_ranges(), || PartCounter {
            parts: Arc::clone(&parts),
        })?;
        let offers = Arc::new(OffersByPart::new(parts.place_ranges()?)?);
        let supplier_nations = supplier_nations
            .join()
            .expect("a failed scan is an error, not a panic")?;

        // Listing the line items' many row groups takes a while: it is
        // done beside the scan of the offers.
        let line_items = scope.spawn(|| context.load_table("lineitem"));
        let part_suppliers = context.load_table("partsupp")?;
        let offer_part = context.find_column(&part_suppliers, "ps_partkey")?;
        let offer_supplier = context.find_column(&part_suppliers, "ps_suppkey")?;
        let offer_cost = context.find_column(&part_suppliers, "ps_supplycost")?;
        scan_row_groups(
            context.dispatcher,
            &part_suppliers,
            &[offer_part, offer_supplier, offer_cost],
            || OfferConsumer {
                part_key: offer_part,
                supplier_key: offer_supplier,
                cost: offer_cost,
                parts: Arc::clone(&parts),
                nations: Arc::clone(&supplier_nations),
                offers: Arc::clone(&offers),
                part_keys: Vec::new(),
                rows: Vec::new(),
                supplier_keys: Vec::new(),
                costs: Vec::new(),
            },
        )?;
        let mut offers = Arc::into_inner(offers).expect("the scan's consumers are gone");
        offers.finish_inserting()?;
        let offers = Arc::new(offers);
        let years = years
            .join()
            .expect("a failed scan is an error, not a panic")?;
        let line_items = line_items
            .join()
            .expect("listing row groups does not panic")?;
        Ok::<_, Error>((parts, offers, years, line_items))
    })?;

    let order_key = context.find_column(&line_items, "l_orderkey")?;
    let part_key = context.find_column(&line_items, "l_partkey")?;
    let supplier_key = context.find_column(&line_items, "l_suppkey")?;
    let price = context.find_column(&line_items, "l_extendedprice")?;
    let discount = context.find_column(&line_items, "l_discount")?;
    let quantity = context.find_column(&line_items, "l_quantity")?;
    let discount_scale = context.find_scale(&line_items, discount)?;
    let profit_scale = context.find_scale(&line_items, price)? + discount_scale;
    let part_suppliers = context.load_table("partsupp")?;
    let cost = context.find_column(&part_suppliers, "ps_supplycost")?;
    let cost_scale =
        context.find_scale(&part_suppliers, cost)? + context.find_scale(&line_items, quantity)?;
    match context.result_columns.get(2) {
        Some((_, DataType::Decimal128(_, scale) | DataType::Decimal64(_, scale)))
            if i64::from(*scale) == i64::from(profit_scale) && cost_scale == profit_scale => {}
        _ => {
            return Err(Error::Unsupported(
                "the profit is not returned at the scale it is summed at".into(),
            ));
        }
    }
    let group_count = 16 * (nation_codes.len() + 1);
    let range_count = parts.count_keys().div_ceil(KEYS_PER_RANGE as usize);
    let consumers = scan_row_groups(
        context.dispatcher,
        &line_items,
        &[order_key, part_key, supplier_key, price, discount, quantity],
        || LineItemConsumer {
            order_key,
            part_key,
            supplier_key,
            price,
            discount,
            quantity,
            whole_share: 10i64.pow(discount_scale),
            parts: Arc::clone(&parts),
            offers: Arc::clone(&offers),
            years: Arc::clone(&years),
            profits: vec![0; group_count],
            line_counts: vec![0; group_count],
            refusal: None,
            held: Vec::with_capacity(ROW_GROUPS_TOGETHER),
            gathered: None,
            range_count,
            members: Vec::new(),
            member_ends: Vec::new(),
            kept: Vec::new(),
            part_keys: Vec::new(),
            row_marks: Vec::new(),
            marks_before: Vec::new(),
            rows: Vec::new(),
            row_part_places: Vec::new(),
            supplier_keys: Vec::new(),
            row_offers: Vec::new(),
            prices: Vec::new(),
            discount_indices: Vec::new(),
            quantity_indices: Vec::new(),
            order_key_bits: Vec::new(),
        },
    )?;

    if let Some(reason) = consumers
        .iter()
        .find_map(|consumer| consumer.refusal.clone())
    {
        return Err(Error::Unsupported(reason));
    }
    // A nation and year none of whose line items count has no row. The
    // nations are in the order of their names.
    let mut rows: Vec<(&str, i32, i128)> = Vec::new();
    for (place, (_, name)) in nations.iter().enumerate() {
        let mut nation_rows = Vec::new();
        for year_code in 1..16 {
            let group = 16 * (place + 1) + year_code;
            let line_count: u64 = consumers
                .iter()
                .map(|consumer| consumer.line_counts[group])
                .sum();
            let Some(year) = years.years.read_year(year_code).filter(|_| line_count > 0) else {
                continue;
            };
            let profit = consumers
                .iter()
                .map(|consumer| consumer.profits[group])
                .sum();
            nation_rows.push((name.as_str(), year, profit));
        }
        nation_rows.sort_unstable_by_key(|(_, year, _)| std::cmp::Reverse(*year));
        rows.append(&mut nation_rows);
    }
    ResultValues::build_batch(
        context.result_columns,
        vec![
            ResultValues::Text(rows.iter().map(|(name, _, _)| name.to_string()).collect()),
            ResultValues::Int64(rows.iter().map(|(_, year, _)| i64::from(*year)).collect()),
            ResultValues::Decimal(rows.iter().map(|(_, _, profit)| *profit).collect()),
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_offer_is_read_at_the_place_and_supplier_it_was_put_in_for() {
        let offers = OffersByPart::new(100).unwrap();
        for place in 0..100 {
            offers.insert(place, 7, place * 3, 2).unwrap();
        }

        let read = offers.read(40, 7);
        let missing = offers.read(40, 8);

        assert_eq!(read, OffersByPart::join_offer(120, 2));
        assert_eq!(missing, 0);
    }

    #[test]
    fn a_part_keeps_more_offers_than_its_line_holds() {
        let mut offers = OffersByPart::new(2).unwrap();
        for supplier_key in 0..6 {
            offers
                .insert(1, supplier_key, 10 * supplier_key, 3)
                .unwrap();
        }
        offers.finish_inserting().unwrap();

        let read = [0, 5, 6].map(|supplier_key| offers.read(1, supplier_key));

        assert_eq!(
            read,
            [
                OffersByPart::join_offer(0, 3),
                OffersByPart::join_offer(50, 3),
                0
            ]
        );
    }

    #[test]
    fn a_supplier_offers_a_part_once() {
        let offers = OffersByPart::new(4).unwrap();
        offers.insert(2, 9, 1, 1).unwrap();

        let second = offers.insert(2, 9, 2, 1);

        assert!(matches!(second, Err(Error::Unsupported(_))));
    }

    #[test]
    fn a_part_has_its_place_among_the_parts_of_the_set() {
        let parts = PartSet::new(1000).unwrap();
        for part_key in [700, 3, 64, 999] {
            parts.insert(part_key).unwrap();
        }
        parts.count_range(0);

        let part_count = parts.place_ranges().unwrap();

        assert_eq!(part_count, 4);
        assert_eq!(
            [3, 64, 700, 999].map(|key| parts.find_place(key)),
            [0, 1, 2, 3]
        );
    }

    #[test]
    fn gathered_keys_in_the_set_are_kept_with_their_rows() {
        let parts = PartSet::new(2 * KEYS_PER_RANGE).unwrap();
        parts.insert(5).unwrap();
        parts.insert(KEYS_PER_RANGE + 7).unwrap();
        let mut gathered = GatheredKeys::new(3, 3 * 64).unwrap();
        gathered.start_row_group();
        gathered.gather(0, &[5, 9, KEYS_PER_RANGE + 7, 5]);
        let mut kept = [0; 65];

        let kept_of_first = parts.keep_members(gathered.read_entries(0, 0), 0, &mut kept);
        let first = kept[..kept_of_first].to_vec();
        let kept_of_second =
            parts.keep_members(gathered.read_entries(1, 0), KEYS_PER_RANGE, &mut kept);
        let second = kept[..kept_of_second].to_vec();

        assert_eq!(first, [5, 3 << 32 | 5]);
        assert_eq!(second, [2 << 32 | u64::from(KEYS_PER_RANGE + 7)]);
    }

    #[test]
    fn a_key_many_rows_after_the_last_of_its_range_keeps_its_row() {
        let parts = PartSet::new(KEYS_PER_RANGE - 1).unwrap();
        parts.insert(5).unwrap();
        let mut gathered = GatheredKeys::new(1, 64).unwrap();
        gathered.start_row_group();
        gathered.gather(0, &[5]);
        gathered.gather(100_000, &[5]);
        let mut kept = [0; 65];

        let kept_count = parts.keep_members(gathered.read_entries(0, 0), 0, &mut kept);

        assert_eq!(kept[..kept_count], [5, 100_000 << 32 | 5]);
    }

    #[test]
    fn keys_a_full_range_has_no_room_for_are_set_aside() {
        let mut gathered = GatheredKeys::new(1, 16).unwrap();
        gathered.start_row_group();

        gathered.gather(0, &[7; 18]);

        assert_eq!(gathered.read_entries(0, 0).len(), 16);
        assert_eq!(gathered.spilled, [(0, 16, 7), (0, 17, 7)]);
    }

    #[test]
    fn a_year_keeps_the_code_it_was_first_given() {
        let years = YearCodes::new();

        let codes = [1995, 1992, 1995].map(|year| years.find_code(year).unwrap());

        assert_eq!(codes, [1, 2, 1]);
        assert_eq!(years.read_year(2), Some(1992));
        assert_eq!(years.read_year(3), None);
    }

    #[test]
    fn days_are_given_the_codes_of_their_years() {
        let years = YearCodes::new();
        let mut codes = [0; 4];

        years
            .find_codes(&[9_496, 9_495, 8_766, 9_500], &mut codes)
            .unwrap();

        let years_of_codes = codes.map(|code| years.read_year(usize::from(code)));
        assert_eq!(
            years_of_codes,
            [Some(1996), Some(1995), Some(1994), Some(1996)]
        );
    }

    #[test]
    fn a_day_is_of_its_year() {
        let days = [-1, 0, 364, 365, 9_495, 9_496, 11_016];

        let years = days.map(YearCodes::find_year_of_day);

        assert_eq!(years, [1969, 1970, 1970, 1971, 1995, 1996, 2000]);
    }

    #[test]
    fn a_part_is_in_the_set_once_inserted() {
        let parts = PartSet::new(1000).unwrap();

        parts.insert(700).unwrap();

        assert_eq!(
            [
                parts.contains(700),
                parts.contains(701),
                parts.contains(5000)
            ],
            [true, false, false]
        );
        assert!(parts.insert(700).is_err());
    }
}
