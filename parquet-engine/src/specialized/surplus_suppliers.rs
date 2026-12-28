//! The suppliers of one nation that offer a part whose name starts with
//! given letters and have more of it in stock than a share of what they
//! shipped of it in a range of days.
//!
//! Few line items matter: those of an offer whose supplier is of the nation
//! and whose part has the name, shipped in the range. They are found by
//! what is cheapest to ask first:
//!
//! - The suppliers of the nation and the parts with the name are a bit a
//!   key. The offers are stored by part, so the offers of the named parts
//!   are found in one walk over a row group's part keys, and kept when
//!   their supplier is of the nation.
//! - A line item's day is asked first: many rows at a time, from a
//!   dictionary. Of the rows in range, the supplier is asked next, of a
//!   small table that tells most suppliers without a kept offer apart and
//!   stays at hand. Only the line items that pass give their part's key,
//!   and only those of a kept offer their quantity.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::RecordBatch;

use super::ascending::AscendingKeys;
use super::columns::{ByteArrayChunk, DeltaReader, IndexPicker, IndexReader};
use super::huge::HugeWords;
use super::index_set::{IndexFlags, RowMarks};
use super::result::ResultValues;
use super::scan::{
    IndexConsumer, RowGroupConsumer, RowGroupPages, consume_indices, scan_row_groups,
};
use super::{Error, Literals, QueryContext};
use crate::ParquetTable;

pub const STATEMENT: &str = include_str!("statements/surplus_suppliers.sql");

/// How many lookups ahead of the one being made a table's memory is asked
/// for.
const LOOKUPS_AHEAD: usize = 32;

/// How many supplier keys of a row group are decoded before they are asked
/// about: few enough to stay at hand, and a whole number of the words rows
/// are marked in.
const KEYS_TOGETHER: usize = 32768;

/// A set of keys, a bit each up to the largest. Shared by the workers.
pub(super) struct KeySet {
    /// Bit `key % 64` of word `key / 64` is set for a key in the set.
    words: HugeWords,
}

impl KeySet {
    fn new(largest_key: u32) -> Result<Self, Error> {
        Ok(Self {
            words: HugeWords::new(largest_key as usize / 64 + 1)?,
        })
    }

    /// A set that reaches the largest value the statistics of `table` give
    /// its column `key`.
    pub(super) fn new_for_keys_of(table: &ParquetTable, key: usize) -> Result<Self, Error> {
        let mut largest_key = 0;
        for row_group in table.row_groups() {
            let (lowest, highest) = RowGroupPages::read_bounds_of(row_group, key)?;
            if lowest < 0 || highest > i64::from(u32::MAX) {
                return Err(Error::Unsupported("a key does not fit 32 bits".into()));
            }
            largest_key = largest_key.max(highest);
        }
        Self::new(largest_key as u32)
    }

    pub(super) fn insert(&self, key: u32) -> Result<(), Error> {
        self.words
            .as_slice()
            .get(key as usize / 64)
            .ok_or_else(|| Error::Unsupported("a key above its table's largest".into()))?
            .fetch_or(1 << (key % 64), Ordering::Relaxed);
        Ok(())
    }

    /// Whether `key` is in the set. A key past the largest is not.
    #[inline(always)]
    pub(super) fn contains(&self, key: u32) -> bool {
        match self.words.as_slice().get(key as usize / 64) {
            Some(word) => word.load(Ordering::Relaxed) >> (key % 64) & 1 != 0,
            None => false,
        }
    }

    /// Asks for the memory that tells whether `key` is in the set.
    #[inline(always)]
    pub(super) fn prefetch(&self, key: u32) {
        super::bits::prefetch_at(self.words.as_slice(), key as usize / 64);
    }

    /// Appends to `distances` how far above `lowest` each key of the set
    /// from `lowest` to `highest` is, in ascending order.
    fn list_between(&self, lowest: u32, highest: u32, distances: &mut Vec<u32>) {
        let words = self.words.as_slice();
        let last_word = (highest as usize / 64).min(words.len().saturating_sub(1));
        for word_index in lowest as usize / 64..=last_word {
            let mut word = words[word_index].load(Ordering::Relaxed);
            while word != 0 {
                let key = word_index as u32 * 64 + word.trailing_zeros();
                if (lowest..=highest).contains(&key) {
                    distances.push(key - lowest);
                }
                word &= word - 1;
            }
        }
    }
}

/// Reads the keys of the nations with a given name.
struct NationConsumer {
    key: usize,
    name: usize,
    wanted_name: Arc<str>,
    keys: Vec<i64>,
}

impl RowGroupConsumer for NationConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let mut keys = vec![0i64; row_group.row_count()];
        DeltaReader::new(row_group.column(self.key)?)?.read(&mut keys);
        let names = ByteArrayChunk::read(row_group.column(self.name)?)?;
        for (row, key) in keys.into_iter().enumerate() {
            if names.read_value(row) == self.wanted_name.as_bytes() {
                self.keys.push(key);
            }
        }
        Ok(())
    }
}

/// Puts the suppliers of the given nations in a set.
struct SupplierConsumer {
    key: usize,
    nation: usize,
    nations: Arc<Vec<i64>>,
    suppliers: Arc<KeySet>,
    keys: Vec<u32>,
    nation_indices: Vec<u8>,
}

impl RowGroupConsumer for SupplierConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        let nation_chunk = row_group.column(self.nation)?;
        let is_index_wanted: Vec<bool> = nation_chunk
            .read_i64_dictionary()?
            .iter()
            .map(|nation| self.nations.contains(nation))
            .collect();
        self.nation_indices.resize(rows, 0);
        IndexReader::new(nation_chunk, 8)?.read(&mut self.nation_indices);
        self.keys.resize(rows, 0);
        DeltaReader::new(row_group.column(self.key)?)?.read_u32(&mut self.keys);
        for (key, nation_index) in self.keys.iter().zip(&self.nation_indices) {
            let is_wanted = is_index_wanted
                .get(usize::from(*nation_index))
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            if *is_wanted {
                self.suppliers.insert(*key)?;
            }
        }
        Ok(())
    }
}

/// Puts the parts whose name starts with given bytes in a set.
struct PartConsumer {
    key: usize,
    name: usize,
    name_start: Arc<str>,
    parts: Arc<KeySet>,
    keys: Vec<u32>,
    named_rows: Vec<usize>,
}

impl RowGroupConsumer for PartConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        self.named_rows.clear();
        ByteArrayChunk::find_rows_starting(
            row_group.column(self.name)?,
            self.name_start.as_bytes(),
            &mut self.named_rows,
        )?;
        if self.named_rows.is_empty() {
            return Ok(());
        }
        self.keys.resize(row_group.row_count(), 0);
        DeltaReader::new(row_group.column(self.key)?)?.read_u32(&mut self.keys);
        for row in &self.named_rows {
            self.parts.insert(self.keys[*row])?;
        }
        Ok(())
    }
}

/// A supplier's offer of a part, and how many of it the supplier has.
struct Offer {
    supplier: u32,
    part: u32,
    stock: i32,
}

/// Keeps the offers of the named parts by the suppliers of the nation.
struct OfferConsumer {
    part_key: usize,
    supplier_key: usize,
    stock: usize,
    parts: Arc<KeySet>,
    suppliers: Arc<KeySet>,
    offers: Vec<Offer>,
    /// The named parts of a row group's range of keys, as distances from
    /// its lowest, and the first row and the count of each one's offers.
    wanted_parts: Vec<u32>,
    found_rows: Vec<(u32, u32)>,
    /// The rows of those offers, their parts' keys and their suppliers'.
    rows: Vec<usize>,
    row_parts: Vec<u32>,
    supplier_keys: Vec<u32>,
}

impl RowGroupConsumer for OfferConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let (lowest_part, highest_part) = row_group.read_integer_bounds(self.part_key)?;
        if lowest_part < 0 || highest_part > i64::from(u32::MAX) {
            return Err(Error::Unsupported("a part key does not fit 32 bits".into()));
        }
        self.wanted_parts.clear();
        self.parts.list_between(
            lowest_part as u32,
            highest_part as u32,
            &mut self.wanted_parts,
        );
        if self.wanted_parts.is_empty() {
            return Ok(());
        }
        self.found_rows.resize(self.wanted_parts.len(), (0, 0));
        AscendingKeys::find_rows(
            row_group.column(self.part_key)?,
            lowest_part,
            &self.wanted_parts,
            &mut self.found_rows,
        )?;
        self.rows.clear();
        self.row_parts.clear();
        for ((first_row, offer_count), part) in self.found_rows.iter().zip(&self.wanted_parts) {
            for place in 0..*offer_count {
                self.rows.push((first_row + place) as usize);
                self.row_parts.push(lowest_part as u32 + part);
            }
        }
        if self.rows.is_empty() {
            return Ok(());
        }

        let (lowest_supplier, highest_supplier) =
            row_group.read_integer_bounds(self.supplier_key)?;
        if lowest_supplier < 0 || highest_supplier > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a supplier key does not fit 32 bits".into(),
            ));
        }
        self.supplier_keys.clear();
        DeltaReader::new(row_group.column(self.supplier_key)?)?
            .read_u32_rows(&self.rows, &mut self.supplier_keys);
        let stock_chunk = row_group.column(self.stock)?;
        let mut stocks: Option<(Vec<i32>, IndexPicker)> = None;
        for ((row, part), supplier) in self
            .rows
            .iter()
            .zip(&self.row_parts)
            .zip(&self.supplier_keys)
        {
            if !self.suppliers.contains(*supplier) {
                continue;
            }
            if stocks.is_none() {
                stocks = Some((
                    stock_chunk.read_i32_dictionary()?,
                    IndexPicker::new(stock_chunk)?,
                ));
            }
            let (stock_of_index, stock_indices) = stocks.as_mut().expect("read just above");
            let stock = stock_of_index
                .get(stock_indices.pick(*row) as usize)
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            self.offers.push(Offer {
                supplier: *supplier,
                part: *part,
                stock: *stock,
            });
        }
        Ok(())
    }
}

/// The offers kept, found by supplier and part, with what was shipped of
/// each. Shared by the workers, which fill it and add to it together.
struct OfferTable {
    /// Three bits of one word for every supplier with an offer: most
    /// suppliers without one find a bit of theirs unset, in memory that
    /// stays at hand.
    supplier_places: HugeWords,
    /// A bit for every place an offer's supplier and part hash to.
    pair_places: HugeWords,
    /// Open slots: one more than a supplier's key above a part's, at the
    /// first free slot from the one the pair hashes to. Zero is a free
    /// slot.
    slot_pairs: HugeWords,
    /// A half a slot: the stock of the slot's offer.
    slot_stocks: HugeWords,
    /// A word a slot: the quantity shipped of the slot's offer, in the
    /// column's smallest units.
    slot_quantities: HugeWords,
    /// A half a slot: how many line items that quantity is from.
    slot_line_counts: HugeWords,
}

impl OfferTable {
    /// A table with room for `offer_count` offers.
    fn new(offer_count: usize) -> Result<Self, Error> {
        let slot_count = (offer_count * 2).next_power_of_two().max(64);
        // At least two words of places: a supplier's word is found by the
        // top bits of its hash.
        let place_count = (offer_count * 4).next_power_of_two().max(128);
        Ok(Self {
            supplier_places: HugeWords::new(place_count / 64)?,
            pair_places: HugeWords::new(place_count / 64)?,
            slot_pairs: HugeWords::new(slot_count)?,
            slot_stocks: HugeWords::new(slot_count / 2)?,
            slot_quantities: HugeWords::new(slot_count)?,
            slot_line_counts: HugeWords::new(slot_count / 2)?,
        })
    }

    #[inline(always)]
    fn pair(supplier: u32, part: u32) -> u64 {
        u64::from(supplier) << 32 | u64::from(part)
    }

    #[inline(always)]
    fn hash(key: u64) -> u64 {
        key.wrapping_mul(0x9E37_79B9_7F4A_7C15)
    }

    /// The word of a supplier's three bits, and the bits.
    #[inline(always)]
    fn find_supplier_places(&self, supplier: u32) -> (usize, u64) {
        let hash = Self::hash(u64::from(supplier));
        let word = (hash >> (64 - self.supplier_places.as_slice().len().trailing_zeros())) as usize;
        let bits = 1 << (hash >> 20 & 63) | 1 << (hash >> 26 & 63) | 1 << (hash >> 32 & 63);
        (word, bits)
    }

    #[inline(always)]
    fn find_pair_place(&self, hash: u64) -> usize {
        (hash >> 16) as usize & (self.pair_places.as_slice().len() * 64 - 1)
    }

    #[inline(always)]
    fn find_first_slot(&self, hash: u64) -> usize {
        (hash >> (64 - self.slot_pairs.as_slice().len().trailing_zeros())) as usize
    }

    /// Puts an offer in. Fails for an offer made twice, of which a line
    /// item would count for both.
    fn insert(&self, offer: &Offer) -> Result<(), Error> {
        let pair = Self::pair(offer.supplier, offer.part);
        let stored_pair = pair
            .checked_add(1)
            .ok_or_else(|| Error::Unsupported("a key of all ones".into()))?;
        let hash = Self::hash(pair);
        let slots = self.slot_pairs.as_slice();
        let mut slot = self.find_first_slot(hash);
        loop {
            match slots[slot].compare_exchange(0, stored_pair, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(taken_by) if taken_by == stored_pair => {
                    return Err(Error::Unsupported("a supplier offers a part twice".into()));
                }
                Err(_) => slot = (slot + 1) & (slots.len() - 1),
            }
        }
        self.slot_stocks.as_halves()[slot].store(offer.stock as u32, Ordering::Relaxed);
        let place = self.find_pair_place(hash);
        self.pair_places.as_slice()[place / 64].fetch_or(1 << (place % 64), Ordering::Relaxed);
        let (word, bits) = self.find_supplier_places(offer.supplier);
        self.supplier_places.as_slice()[word].fetch_or(bits, Ordering::Relaxed);
        Ok(())
    }

    /// Whether `supplier` may have an offer: no supplier with one is told
    /// it has none.
    #[inline(always)]
    fn may_supply(&self, supplier: u32) -> bool {
        let (word, bits) = self.find_supplier_places(supplier);
        self.supplier_places.as_slice()[word].load(Ordering::Relaxed) & bits == bits
    }

    /// Asks for the memory that tells whether the pair with `hash` may be
    /// an offer.
    #[inline(always)]
    fn prefetch(&self, hash: u64) {
        super::bits::prefetch_at(self.pair_places.as_slice(), self.find_pair_place(hash) / 64);
    }

    /// Whether the pair with `hash` may be an offer: no offer's pair is
    /// told it is not.
    #[inline(always)]
    fn may_hold(&self, hash: u64) -> bool {
        let place = self.find_pair_place(hash);
        self.pair_places.as_slice()[place / 64].load(Ordering::Relaxed) >> (place % 64) & 1 != 0
    }

    /// The slot of the offer `pair` is, if any.
    #[inline]
    fn find(&self, pair: u64) -> Option<usize> {
        let slots = self.slot_pairs.as_slice();
        let mut slot = self.find_first_slot(Self::hash(pair));
        loop {
            let slot_pair = slots[slot].load(Ordering::Relaxed);
            if slot_pair == pair.wrapping_add(1) {
                return Some(slot);
            }
            if slot_pair == 0 {
                return None;
            }
            slot = (slot + 1) & (slots.len() - 1);
        }
    }

    /// Counts a line item of `quantity` for the offer in `slot`.
    #[inline]
    fn add_shipped(&self, slot: usize, quantity: i64) {
        self.slot_quantities.as_slice()[slot].fetch_add(quantity as u64, Ordering::Relaxed);
        self.slot_line_counts.as_halves()[slot].fetch_add(1, Ordering::Relaxed);
    }

    /// The suppliers of the offers that have some line item counted and
    /// more in stock than `share` of what was shipped, in the smallest
    /// units of a share times those of a quantity, `stock_units` of which
    /// make one of the stock: in ascending order, each once.
    fn list_suppliers_with_surplus(&self, share: i64, stock_units: i128) -> Vec<u32> {
        let stocks = self.slot_stocks.as_halves();
        let quantities = self.slot_quantities.as_slice();
        let line_counts = self.slot_line_counts.as_halves();
        let mut suppliers = Vec::new();
        for (slot, slot_pair) in self.slot_pairs.as_slice().iter().enumerate() {
            let slot_pair = slot_pair.load(Ordering::Relaxed);
            if slot_pair == 0 || line_counts[slot].load(Ordering::Relaxed) == 0 {
                continue;
            }
            let stock = stocks[slot].load(Ordering::Relaxed) as i32;
            let shipped = quantities[slot].load(Ordering::Relaxed) as i64;
            if i128::from(stock) * stock_units > i128::from(share) * i128::from(shipped) {
                suppliers.push(((slot_pair - 1) >> 32) as u32);
            }
        }
        suppliers.sort_unstable();
        suppliers.dedup();
        suppliers
    }
}

/// Puts the offers some workers kept into the table: the lists are handed
/// out by number.
struct OfferPlacer {
    kept_offers: Arc<Vec<Vec<Offer>>>,
    offers: Arc<OfferTable>,
}

impl IndexConsumer for OfferPlacer {
    fn consume(&mut self, index: usize) -> Result<(), Error> {
        for offer in &self.kept_offers[index] {
            self.offers.insert(offer)?;
        }
        Ok(())
    }
}

/// Finds the line items of the kept offers shipped in the range of days,
/// and notes each one's quantity.
struct LineItemConsumer {
    part_key: usize,
    supplier_key: usize,
    date: usize,
    quantity: usize,
    /// The first day of the range and the day after its last, in days since
    /// 1970-01-01.
    first_date: i32,
    end_date: i32,
    offers: Arc<OfferTable>,
    marks_in_range: RowMarks,
    keys_together: Vec<u32>,
    /// The rows in range whose supplier may have a kept offer, at the
    /// front, with their suppliers' keys and their parts'.
    rows: Vec<usize>,
    supplier_keys: Vec<u32>,
    part_keys: Vec<u32>,
    /// The rows of a kept offer, and its slot.
    offered: Vec<(usize, usize)>,
}

impl RowGroupConsumer for LineItemConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        if rows == 0 {
            return Ok(());
        }
        let (lowest_supplier, highest_supplier) =
            row_group.read_integer_bounds(self.supplier_key)?;
        let (lowest_part, highest_part) = row_group.read_integer_bounds(self.part_key)?;
        if lowest_supplier < 0
            || highest_supplier > i64::from(u32::MAX)
            || lowest_part < 0
            || highest_part > i64::from(u32::MAX)
        {
            return Err(Error::Unsupported("a key does not fit 32 bits".into()));
        }
        let date_chunk = row_group.column(self.date)?;
        let is_date_in_range: Vec<bool> = date_chunk
            .read_i32_dictionary()?
            .iter()
            .map(|date| (self.first_date..self.end_date).contains(date))
            .collect();
        IndexReader::new(date_chunk, 16)?.mark_members(
            &IndexFlags::new(&is_date_in_range),
            rows,
            &mut self.marks_in_range,
        )?;
        // The suppliers' keys are decoded a few at a time, and those of the
        // rows in range asked about while they are at hand. A row is kept
        // only if its supplier may have a kept offer.
        let in_range_count = self.marks_in_range.count_rows();
        if in_range_count == 0 {
            return Ok(());
        }
        if self.rows.len() < in_range_count {
            self.rows.resize(in_range_count, 0);
            self.supplier_keys.resize(in_range_count, 0);
        }
        let offers = &*self.offers;
        let mut supplier_reader = DeltaReader::new(row_group.column(self.supplier_key)?)?;
        let keys_together = &mut self.keys_together[..];
        let kept_rows = &mut self.rows[..];
        let kept_keys = &mut self.supplier_keys[..];
        let marks_in_range = &self.marks_in_range;
        let mut kept = 0;
        let mut first_row = 0;
        while first_row < rows {
            let count = KEYS_TOGETHER.min(rows - first_row);
            let keys = &mut keys_together[..count];
            supplier_reader.read_u32(keys);
            for word_index in first_row / 64..(first_row + count).div_ceil(64) {
                // Which of the word's rows in range pass is gathered
                // before any is written down: nothing asked waits for
                // where an earlier answer goes.
                let keys_of_word = &keys[word_index * 64 - first_row..];
                let mut word = marks_in_range.read_word(word_index);
                let mut passed = 0u64;
                while word != 0 {
                    let bit = word.trailing_zeros();
                    let passes = offers.may_supply(keys_of_word[bit as usize]);
                    passed |= u64::from(passes) << bit;
                    word &= word - 1;
                }
                while passed != 0 {
                    let bit = passed.trailing_zeros() as usize;
                    kept_rows[kept] = word_index * 64 + bit;
                    kept_keys[kept] = keys_of_word[bit];
                    kept += 1;
                    passed &= passed - 1;
                }
            }
            first_row += count;
        }
        if kept == 0 {
            return Ok(());
        }

        self.part_keys.clear();
        DeltaReader::new(row_group.column(self.part_key)?)?
            .read_u32_rows(&self.rows[..kept], &mut self.part_keys);
        self.offered.clear();
        let supplier_keys = &self.supplier_keys[..kept];
        for (line, ((row, supplier), part)) in self.rows[..kept]
            .iter()
            .zip(supplier_keys)
            .zip(&self.part_keys)
            .enumerate()
        {
            if let Some(part_ahead) = self.part_keys.get(line + LOOKUPS_AHEAD) {
                let pair_ahead = OfferTable::pair(supplier_keys[line + LOOKUPS_AHEAD], *part_ahead);
                offers.prefetch(OfferTable::hash(pair_ahead));
            }
            let pair = OfferTable::pair(*supplier, *part);
            if offers.may_hold(OfferTable::hash(pair))
                && let Some(offer) = offers.find(pair)
            {
                self.offered.push((*row, offer));
            }
        }
        if self.offered.is_empty() {
            return Ok(());
        }

        let quantity_chunk = row_group.column(self.quantity)?;
        let quantity_of_index = quantity_chunk.read_i64_dictionary()?;
        let mut quantity_indices = IndexPicker::new(quantity_chunk)?;
        for (row, offer) in &self.offered {
            let quantity = quantity_of_index
                .get(quantity_indices.pick(*row) as usize)
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            offers.add_shipped(*offer, *quantity);
        }
        Ok(())
    }
}

/// Reads the name and address of the suppliers with given keys.
struct SupplierDetailConsumer {
    key: usize,
    name: usize,
    address: usize,
    /// The keys wanted, in ascending order.
    wanted: Arc<Vec<u32>>,
    /// Per row group that has some: its lowest key, and the names and
    /// addresses of its wanted suppliers in row order.
    found: Vec<(i64, Vec<Vec<u8>>, Vec<Vec<u8>>)>,
}

impl RowGroupConsumer for SupplierDetailConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.key)?;
        let from = self
            .wanted
            .partition_point(|key| i64::from(*key) < lowest_key);
        let to = self
            .wanted
            .partition_point(|key| i64::from(*key) <= highest_key);
        if from == to {
            return Ok(());
        }
        let distances: Vec<u32> = self.wanted[from..to]
            .iter()
            .map(|key| (i64::from(*key) - lowest_key) as u32)
            .collect();
        let mut found_rows = vec![(0, 0); distances.len()];
        AscendingKeys::find_rows(
            row_group.column(self.key)?,
            lowest_key,
            &distances,
            &mut found_rows,
        )?;
        let rows: Vec<usize> = found_rows
            .iter()
            .flat_map(|(first_row, row_count)| (*first_row as usize..).take(*row_count as usize))
            .collect();
        if rows.is_empty() {
            return Ok(());
        }
        self.found.push((
            lowest_key,
            ByteArrayChunk::read_rows(row_group.column(self.name)?, &rows)?,
            ByteArrayChunk::read_rows(row_group.column(self.address)?, &rows)?,
        ));
        Ok(())
    }
}

/// The statement's constants: the start of a part's name followed by `%`,
/// the share of the shipped quantity, the first day of the range and the
/// day after its last, and the nation's name.
pub fn run(context: &QueryContext<'_>, literals: &Literals) -> Result<RecordBatch, Error> {
    let name_start: Arc<str> = match literals.read_text(0).strip_suffix('%') {
        Some(start) if !start.is_empty() && !start.contains(['%', '_', '\\']) => Arc::from(start),
        _ => {
            return Err(Error::Unsupported(
                "the name is not asked to start with given letters".into(),
            ));
        }
    };
    let share_scale = match literals.read_text(1).split_once('.') {
        Some((_, fraction)) => fraction.len() as u32,
        None => 0,
    };
    let share = literals.read_decimal(1, share_scale)?;
    let first_date = literals.read_date(2)?;
    let end_date = literals.read_date(3)?;
    let nation_name: Arc<str> = Arc::from(literals.read_text(4));

    let (suppliers_table, line_items, kept_offers) = std::thread::scope(|scope| {
        // Listing the many row groups of the large tables takes a while:
        // it is done beside the scans of the small ones.
        let line_items = scope.spawn(|| context.load_table("lineitem"));
        let offers_table = scope.spawn(|| context.load_table("partsupp"));
        let named_parts = scope.spawn(|| {
            let parts = context.load_table("part")?;
            let part_key = context.find_column(&parts, "p_partkey")?;
            let part_name = context.find_column(&parts, "p_name")?;
            let named_parts = Arc::new(KeySet::new_for_keys_of(&parts, part_key)?);
            scan_row_groups(context.dispatcher, &parts, &[part_key, part_name], || {
                PartConsumer {
                    key: part_key,
                    name: part_name,
                    name_start: Arc::clone(&name_start),
                    parts: Arc::clone(&named_parts),
                    keys: Vec::new(),
                    named_rows: Vec::new(),
                }
            })?;
            Ok::<_, Error>(named_parts)
        });

        let nations = context.load_table("nation")?;
        let nation_key = context.find_column(&nations, "n_nationkey")?;
        let nation_name_column = context.find_column(&nations, "n_name")?;
        let nation_keys: Vec<i64> = scan_row_groups(
            context.dispatcher,
            &nations,
            &[nation_key, nation_name_column],
            || NationConsumer {
                key: nation_key,
                name: nation_name_column,
                wanted_name: Arc::clone(&nation_name),
                keys: Vec::new(),
            },
        )?
        .into_iter()
        .flat_map(|consumer| consumer.keys)
        .collect();
        let nation_keys = Arc::new(nation_keys);

        let suppliers_table = context.load_table("supplier")?;
        let supplier_key = context.find_column(&suppliers_table, "s_suppkey")?;
        let supplier_nation = context.find_column(&suppliers_table, "s_nationkey")?;
        let nation_suppliers = Arc::new(KeySet::new_for_keys_of(&suppliers_table, supplier_key)?);
        scan_row_groups(
            context.dispatcher,
            &suppliers_table,
            &[supplier_key, supplier_nation],
            || SupplierConsumer {
                key: supplier_key,
                nation: supplier_nation,
                nations: Arc::clone(&nation_keys),
                suppliers: Arc::clone(&nation_suppliers),
                keys: Vec::new(),
                nation_indices: Vec::new(),
            },
        )?;

        let named_parts = named_parts
            .join()
            .expect("a failed scan is an error, not a panic")?;
        let offers_table = offers_table
            .join()
            .expect("listing row groups does not panic")?;
        let offer_part = context.find_column(&offers_table, "ps_partkey")?;
        let offer_supplier = context.find_column(&offers_table, "ps_suppkey")?;
        let offer_stock = context.find_column(&offers_table, "ps_availqty")?;
        let kept_offers: Vec<Vec<Offer>> = scan_row_groups(
            context.dispatcher,
            &offers_table,
            &[offer_part, offer_supplier, offer_stock],
            || OfferConsumer {
                part_key: offer_part,
                supplier_key: offer_supplier,
                stock: offer_stock,
                parts: Arc::clone(&named_parts),
                suppliers: Arc::clone(&nation_suppliers),
                offers: Vec::new(),
                wanted_parts: Vec::new(),
                found_rows: Vec::new(),
                rows: Vec::new(),
                row_parts: Vec::new(),
                supplier_keys: Vec::new(),
            },
        )?
        .into_iter()
        .map(|consumer| consumer.offers)
        .collect();
        let line_items = line_items
            .join()
            .expect("listing row groups does not panic")?;
        Ok::<_, Error>((suppliers_table, line_items, kept_offers))
    })?;

    let offers = Arc::new(OfferTable::new(kept_offers.iter().map(Vec::len).sum())?);
    let kept_offers = Arc::new(kept_offers);
    consume_indices(context.dispatcher, kept_offers.len(), || OfferPlacer {
        kept_offers: Arc::clone(&kept_offers),
        offers: Arc::clone(&offers),
    })?;
    let line_part = context.find_column(&line_items, "l_partkey")?;
    let line_supplier = context.find_column(&line_items, "l_suppkey")?;
    let line_date = context.find_column(&line_items, "l_shipdate")?;
    let line_quantity = context.find_column(&line_items, "l_quantity")?;
    let quantity_scale = context.find_scale(&line_items, line_quantity)?;
    scan_row_groups(
        context.dispatcher,
        &line_items,
        &[line_part, line_supplier, line_date, line_quantity],
        || LineItemConsumer {
            part_key: line_part,
            supplier_key: line_supplier,
            date: line_date,
            quantity: line_quantity,
            first_date,
            end_date,
            offers: Arc::clone(&offers),
            marks_in_range: RowMarks::default(),
            keys_together: vec![0; KEYS_TOGETHER],
            rows: Vec::new(),
            supplier_keys: Vec::new(),
            part_keys: Vec::new(),
            offered: Vec::new(),
        },
    )?;

    // An offer none of whose line items were shipped in the range has no
    // quantity to compare its stock with, and does not pass.
    let stock_units = 10i128.pow(share_scale + quantity_scale);
    let wanted_suppliers = Arc::new(offers.list_suppliers_with_surplus(share, stock_units));
    let supplier_key = context.find_column(&suppliers_table, "s_suppkey")?;
    let supplier_name = context.find_column(&suppliers_table, "s_name")?;
    let supplier_address = context.find_column(&suppliers_table, "s_address")?;
    let mut found: Vec<(i64, Vec<Vec<u8>>, Vec<Vec<u8>>)> = scan_row_groups(
        context.dispatcher,
        &suppliers_table,
        &[supplier_key, supplier_name, supplier_address],
        || SupplierDetailConsumer {
            key: supplier_key,
            name: supplier_name,
            address: supplier_address,
            wanted: Arc::clone(&wanted_suppliers),
            found: Vec::new(),
        },
    )?
    .into_iter()
    .flat_map(|consumer| consumer.found)
    .collect();
    found.sort_unstable_by_key(|(lowest_key, _, _)| *lowest_key);
    let mut rows: Vec<(Vec<u8>, Vec<u8>)> = found
        .into_iter()
        .flat_map(|(_, names, addresses)| names.into_iter().zip(addresses))
        .collect();
    // The suppliers come in key order, which is mostly the order of their
    // names already.
    if !rows.windows(2).all(|pair| pair[0].0 <= pair[1].0) {
        rows.sort_by(|left, right| left.0.cmp(&right.0));
    }
    let read_text = |bytes: Vec<u8>| {
        String::from_utf8(bytes).map_err(|_| Error::Unsupported("a text that is not UTF-8".into()))
    };
    let mut names = Vec::with_capacity(rows.len());
    let mut addresses = Vec::with_capacity(rows.len());
    for (name, address) in rows {
        names.push(read_text(name)?);
        addresses.push(read_text(address)?);
    }
    ResultValues::build_batch(
        context.result_columns,
        vec![ResultValues::Text(names), ResultValues::Text(addresses)],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_keys_of_a_set_in_a_range_are_listed_from_its_lowest() {
        let set = KeySet::new(1000).unwrap();
        for key in [3, 64, 200, 201, 999] {
            set.insert(key).unwrap();
        }
        let mut distances = Vec::new();

        set.list_between(64, 201, &mut distances);

        assert_eq!(distances, [0, 136, 137]);
        assert!(set.contains(999) && !set.contains(998) && !set.contains(70_000));
    }

    #[test]
    fn an_offer_is_found_by_its_supplier_and_part() {
        let table = OfferTable::new(500).unwrap();
        for place in 0..500 {
            let offer = Offer {
                supplier: 7 * place,
                part: 1000 - place,
                stock: place as i32,
            };
            table.insert(&offer).unwrap();
        }

        let known = OfferTable::pair(7 * 20, 980);
        let unknown = OfferTable::pair(7 * 20, 981);

        assert!(table.may_supply(7 * 20) && table.may_hold(OfferTable::hash(known)));
        assert!(table.find(known).is_some());
        assert_eq!(table.find(unknown), None);
    }

    #[test]
    fn an_offer_made_twice_is_refused() {
        let table = OfferTable::new(2).unwrap();
        let offer = Offer {
            supplier: 1,
            part: 2,
            stock: 5,
        };
        table.insert(&offer).unwrap();

        let second = table.insert(&offer);

        assert!(matches!(second, Err(Error::Unsupported(_))));
    }

    #[test]
    fn the_suppliers_with_more_stock_than_the_share_shipped_are_listed() {
        let table = OfferTable::new(3).unwrap();
        for (supplier, stock) in [(9, 6), (4, 5), (2, 100)] {
            let offer = Offer {
                supplier,
                part: 1,
                stock,
            };
            table.insert(&offer).unwrap();
        }
        // Supplier 9 and supplier 4 each shipped 10.00 of the part;
        // supplier 2 shipped none.
        for supplier in [9, 4] {
            let slot = table.find(OfferTable::pair(supplier, 1)).unwrap();
            table.add_shipped(slot, 600);
            table.add_shipped(slot, 400);
        }

        let suppliers = table.list_suppliers_with_surplus(5, 1000);

        assert_eq!(suppliers, [9]);
    }
}
