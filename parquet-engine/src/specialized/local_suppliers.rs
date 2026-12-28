//! The revenue each nation of one region has from line items whose supplier
//! and whose order's customer are both of that nation, on orders placed in
//! a range of days.
//!
//! The nations of a region are few, so a nation is a code of one byte, and
//! "which nation is this customer of" a byte in a table with a place per
//! customer key; likewise for the suppliers. Nothing is hashed or joined:
//!
//! - The orders are read for their date; of those in range, the customer's
//!   code is looked up, and the orders of the region's customers are kept
//!   with it: their keys, in key order.
//! - The line items are stored by order key, so the line items of the kept
//!   orders are found in one walk over a row group's keys. Their suppliers'
//!   codes are looked up, and the few line items whose code is the order's
//!   give their price and discount.
//!
//! A code is four bits. Most customers are of no nation of the region, so
//! an order's lookup first asks a table of one bit a key whether its
//! customer has a code at all.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::RecordBatch;
use arrow_schema::DataType;

use super::ascending::AscendingKeys;
use super::bits::{prefetch_at, prefetch_to_write_at};
use super::columns::{ByteArrayChunk, DeltaReader, IndexPicker, IndexReader};
use super::huge::HugeWords;
use super::index_set::{IndexFlags, RowMarks};
use super::result::ResultValues;
use super::scan::{RowGroupConsumer, RowGroupPages, scan_row_groups};
use super::{Error, Literals, QueryContext};
use crate::ParquetTable;

pub const STATEMENT: &str = include_str!("statements/local_suppliers.sql");

/// How many lookups ahead of the one being made a table's byte is asked
/// for.
const LOOKUPS_AHEAD: usize = 32;

/// Reads the keys of the regions with a given name.
struct RegionConsumer {
    key: usize,
    name: usize,
    wanted_name: Arc<str>,
    keys: Vec<i64>,
}

impl RowGroupConsumer for RegionConsumer {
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

/// Reads the key and name of the nations of the given regions.
struct NationConsumer {
    key: usize,
    region: usize,
    name: usize,
    regions: Arc<Vec<i64>>,
    nations: Vec<(i64, String)>,
}

impl RowGroupConsumer for NationConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        let mut keys = vec![0i64; rows];
        DeltaReader::new(row_group.column(self.key)?)?.read(&mut keys);
        let mut regions = vec![0i64; rows];
        DeltaReader::new(row_group.column(self.region)?)?.read(&mut regions);
        let names = ByteArrayChunk::read(row_group.column(self.name)?)?;
        for (row, (key, region)) in keys.into_iter().zip(regions).enumerate() {
            if self.regions.contains(&region) {
                let name = String::from_utf8_lossy(names.read_value(row)).into_owned();
                self.nations.push((key, name));
            }
        }
        Ok(())
    }
}

/// How many words ahead of the one being written a table's memory is asked
/// for.
const WORDS_AHEAD: usize = 256;

/// A code of four bits under every key up to the largest: zero until set.
/// Which keys have one is kept a bit a key as well: a quarter of the memory
/// to ask "has it one" of a table too large to stay at hand whole.
struct CodeByKey {
    /// Sixteen keys a word: the code of key `key` is the four bits from bit
    /// `4 * (key % 16)` of word `key / 16`.
    codes: HugeWords,
    /// Bit `key % 64` of word `key / 64` is set for a key with a code.
    coded: HugeWords,
}

impl CodeByKey {
    /// The largest code a key can have.
    const MAX_CODE: u8 = 15;

    fn new(largest_key: u32) -> Result<Self, Error> {
        Ok(Self {
            codes: HugeWords::new(largest_key as usize / 16 + 1)?,
            coded: HugeWords::new(largest_key as usize / 64 + 1)?,
        })
    }

    /// Puts `code`, which is not zero, under `key`. Fails for a key that
    /// has a code already.
    fn set(&self, key: u32, code: u8) -> Result<(), Error> {
        let shift = 4 * (key % 16);
        let word_before = self
            .codes
            .as_slice()
            .get(key as usize / 16)
            .ok_or_else(|| Error::Unsupported("a key above its table's largest".into()))?
            .fetch_or(u64::from(code) << shift, Ordering::Relaxed);
        if word_before >> shift & u64::from(Self::MAX_CODE) != 0 {
            return Err(Error::Unsupported("two rows share a key".into()));
        }
        self.coded.as_slice()[key as usize / 64].fetch_or(1 << (key % 64), Ordering::Relaxed);
        Ok(())
    }

    /// Puts the codes of `codes`, where zero is none, under `first_key` and
    /// the keys after it, one each, a word of the table at a time. Fails
    /// for a key that has a code already.
    fn set_consecutive(&self, first_key: u32, codes: &[u8]) -> Result<(), Error> {
        /// The codes of eight keys, a byte each, as four bits each.
        fn pack_eight(codes: u64) -> u64 {
            let pairs = (codes | codes >> 4) & 0x00FF_00FF_00FF_00FF;
            let fours = (pairs | pairs >> 8) & 0x0000_FFFF_0000_FFFF;
            (fours | fours >> 16) & 0xFFFF_FFFF
        }
        /// A bit for each of eight codes, a byte each, that is not zero.
        fn mark_eight(codes: u64) -> u64 {
            let top_bits = (codes + 0x7F7F_7F7F_7F7F_7F7F) & 0x8080_8080_8080_8080;
            (top_bits >> 7).wrapping_mul(0x0102_0408_1020_4080) >> 56
        }
        let code_words = self.codes.as_slice();
        if first_key as usize + codes.len() > code_words.len() * 16 {
            return Err(Error::Unsupported("a key above its table's largest".into()));
        }
        let coded_words = self.coded.as_slice();
        let to_word_start = (64 - first_key as usize % 64) % 64;
        let (before, whole) = codes.split_at(to_word_start.min(codes.len()));
        let mut key = first_key;
        for code in before {
            if *code != 0 {
                self.set(key, *code)?;
            }
            key += 1;
        }
        // A word of bits and its four words of codes hold these keys alone.
        let mut sixty_fours = whole.chunks_exact(64);
        let mut codes_before = 0;
        for sixty_four in &mut sixty_fours {
            // A word is changed in one step, which waits for its memory:
            // the words to come are asked for while these are written.
            prefetch_to_write_at(code_words, key as usize / 16 + WORDS_AHEAD);
            prefetch_to_write_at(coded_words, key as usize / 64 + WORDS_AHEAD);
            let mut coded = 0;
            for (place, sixteen) in sixty_four.chunks_exact(16).enumerate() {
                let low = u64::from_le_bytes(sixteen[..8].try_into().expect("eight codes"));
                let high = u64::from_le_bytes(sixteen[8..].try_into().expect("eight codes"));
                coded |= (mark_eight(low) | mark_eight(high) << 8) << (16 * place);
                let packed = pack_eight(low) | pack_eight(high) << 32;
                let word_before =
                    code_words[key as usize / 16 + place].fetch_or(packed, Ordering::Relaxed);
                // Every bit of a code that these keys have now and had
                // before.
                let has_code =
                    (packed | packed >> 1 | packed >> 2 | packed >> 3) & 0x1111_1111_1111_1111;
                codes_before |= word_before & has_code.wrapping_mul(u64::from(Self::MAX_CODE));
            }
            coded_words[key as usize / 64].fetch_or(coded, Ordering::Relaxed);
            key += 64;
        }
        if codes_before != 0 {
            return Err(Error::Unsupported("two rows share a key".into()));
        }
        for code in sixty_fours.remainder() {
            if *code != 0 {
                self.set(key, *code)?;
            }
            key += 1;
        }
        Ok(())
    }

    /// Whether `key` has a code. A key past the largest has none.
    #[inline(always)]
    fn has_code(&self, key: u32) -> bool {
        match self.coded.as_slice().get(key as usize / 64) {
            Some(word) => word.load(Ordering::Relaxed) >> (key % 64) & 1 != 0,
            None => false,
        }
    }

    /// The code under `key`; zero for a key past the largest.
    #[inline(always)]
    fn read(&self, key: u32) -> u8 {
        match self.codes.as_slice().get(key as usize / 16) {
            Some(word) => (word.load(Ordering::Relaxed) >> (4 * (key % 16))) as u8 & Self::MAX_CODE,
            None => 0,
        }
    }

    #[inline(always)]
    fn prefetch_whether_coded(&self, key: u32) {
        prefetch_at(self.coded.as_slice(), key as usize / 64);
    }

    #[inline(always)]
    fn prefetch(&self, key: u32) {
        prefetch_at(self.codes.as_slice(), key as usize / 16);
    }
}

/// A table whose rows have a key and a nation, and the codes its keys are
/// given.
struct KeyTable {
    table: Arc<ParquetTable>,
    key: usize,
    nation: usize,
    codes: Arc<CodeByKey>,
}

impl KeyTable {
    /// Lists `table`'s row groups and maps a table of codes that reaches
    /// its largest key.
    fn list(
        context: &QueryContext<'_>,
        table: &str,
        key: &str,
        nation: &str,
    ) -> Result<Self, Error> {
        let table = context.load_table(table)?;
        let key = context.find_column(&table, key)?;
        let nation = context.find_column(&table, nation)?;
        let mut largest_key = 0;
        for row_group in table.row_groups() {
            let (lowest, highest) = RowGroupPages::read_bounds_of(row_group, key)?;
            if lowest < 0 || highest > i64::from(u32::MAX) {
                return Err(Error::Unsupported("a key does not fit 32 bits".into()));
            }
            largest_key = largest_key.max(highest);
        }
        Ok(Self {
            codes: Arc::new(CodeByKey::new(largest_key as u32)?),
            table,
            key,
            nation,
        })
    }

    /// Gives the key of every row of one of the nations in `nation_codes`
    /// that nation's code.
    fn read_codes(
        self,
        context: &QueryContext<'_>,
        nation_codes: &Arc<Vec<(i64, u8)>>,
    ) -> Result<Arc<CodeByKey>, Error> {
        scan_row_groups(
            context.dispatcher,
            &self.table,
            &[self.key, self.nation],
            || NationCodeConsumer {
                key: self.key,
                nation: self.nation,
                nation_codes: Arc::clone(nation_codes),
                codes: Arc::clone(&self.codes),
                keys: Vec::new(),
                nation_indices: Vec::new(),
                row_codes: Vec::new(),
            },
        )?;
        Ok(self.codes)
    }
}

/// Notes, under the key of every row that is of one of the region's
/// nations, that nation's code. Serves the customers and the suppliers. Two
/// such rows with one key fail it: each would count the other's orders or
/// line items too.
struct NationCodeConsumer {
    key: usize,
    nation: usize,
    /// The key and code of each nation of the region.
    nation_codes: Arc<Vec<(i64, u8)>>,
    codes: Arc<CodeByKey>,
    keys: Vec<u32>,
    nation_indices: Vec<u8>,
    /// The code of each row's nation: zero for a nation not of the region.
    row_codes: Vec<u8>,
}

impl RowGroupConsumer for NationCodeConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        if rows == 0 {
            return Ok(());
        }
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
        // A place for every index eight bits hold: past the dictionary, a
        // code no nation has.
        const NO_SUCH_INDEX: u8 = u8::MAX;
        let mut code_of_any_index = [NO_SUCH_INDEX; 256];
        code_of_any_index[..code_of_index.len()].copy_from_slice(&code_of_index);
        self.row_codes.resize(rows, 0);
        let mut every_code = 0;
        for (code, nation_index) in self.row_codes.iter_mut().zip(&self.nation_indices) {
            *code = code_of_any_index[usize::from(*nation_index)];
            every_code |= *code;
        }
        if every_code == NO_SUCH_INDEX {
            return Err(Error::Unsupported(
                "an index points past its dictionary".into(),
            ));
        }
        // The codes of keys that go up by one are written by whole words.
        let first_key = self.keys[0];
        let are_keys_consecutive = self
            .keys
            .iter()
            .enumerate()
            .fold(0, |differences, (place, key)| {
                differences | (key ^ first_key.wrapping_add(place as u32))
            })
            == 0;
        if are_keys_consecutive {
            return self.codes.set_consecutive(first_key, &self.row_codes);
        }
        for (key, code) in self.keys.iter().zip(&self.row_codes) {
            if *code != 0 {
                self.codes.set(*key, *code)?;
            }
        }
        Ok(())
    }
}

/// The orders one row group holds of those kept.
struct OrderRun {
    lowest_key: i64,
    highest_key: i64,
    /// Which worker kept them, and where among those it kept.
    worker: usize,
    first: usize,
    len: usize,
}

/// Keeps the orders placed in the range of days by a customer of one of the
/// region's nations.
struct OrderConsumer {
    order_key: usize,
    customer_key: usize,
    date: usize,
    /// The first day of the range and the day after its last, in days since
    /// 1970-01-01.
    first_date: i32,
    end_date: i32,
    customer_codes: Arc<CodeByKey>,
    /// Of every order kept, row group after row group and in key order
    /// within one: its key, as its distance from its row group's lowest,
    /// and its customer's code.
    keys: Vec<u32>,
    codes: Vec<u8>,
    runs: Vec<OrderRun>,
    /// The customer's key of each row in range.
    customer_keys: Vec<u32>,
    marks_in_range: RowMarks,
    rows_in_range: Vec<u32>,
    /// Of the rows in range, those of a customer with a code: the row and
    /// the customer's key.
    coded_rows: Vec<(u32, u32)>,
}

impl RowGroupConsumer for OrderConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        if rows == 0 {
            return Ok(());
        }
        let date_chunk = row_group.column(self.date)?;
        let dates = date_chunk.read_i32_dictionary()?;
        let is_date_in_range: Vec<bool> = dates
            .iter()
            .map(|date| (self.first_date..self.end_date).contains(date))
            .collect();
        let dates_in_range = IndexFlags::new(&is_date_in_range);
        IndexReader::new(date_chunk, 16)?.mark_members(
            &dates_in_range,
            rows,
            &mut self.marks_in_range,
        )?;
        self.marks_in_range.list_rows(&mut self.rows_in_range);
        let in_range_count = self.rows_in_range.len();
        if in_range_count == 0 {
            return Ok(());
        }
        let rows_in_range = &self.rows_in_range[..];

        let (lowest_customer, highest_customer) =
            row_group.read_integer_bounds(self.customer_key)?;
        if lowest_customer < 0 || highest_customer > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a customer key does not fit 32 bits".into(),
            ));
        }
        self.customer_keys.resize(rows, 0);
        DeltaReader::new(row_group.column(self.customer_key)?)?.read_u32(&mut self.customer_keys);

        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.order_key)?;
        let mut keys = AscendingKeys::new(row_group.column(self.order_key)?, lowest_key)?;
        let first = self.keys.len();
        // Most customers are of no nation of the region: which rows' are is
        // asked first, a bit each, and only their codes are read.
        self.coded_rows.clear();
        self.coded_rows.resize(in_range_count, (0, 0));
        let mut coded = 0;
        for (place, row) in rows_in_range.iter().enumerate() {
            if let Some(row_ahead) = rows_in_range.get(place + LOOKUPS_AHEAD) {
                self.customer_codes
                    .prefetch_whether_coded(self.customer_keys[*row_ahead as usize]);
            }
            let customer_key = self.customer_keys[*row as usize];
            self.coded_rows[coded] = (*row, customer_key);
            coded += usize::from(self.customer_codes.has_code(customer_key));
        }
        self.coded_rows.truncate(coded);
        for (place, (row, customer_key)) in self.coded_rows.iter().enumerate() {
            if let Some((_, key_ahead)) = self.coded_rows.get(place + LOOKUPS_AHEAD) {
                self.customer_codes.prefetch(*key_ahead);
            }
            self.keys.push(keys.read_at(*row as usize)?);
            self.codes.push(self.customer_codes.read(*customer_key));
        }
        // An order is kept once, so the keys kept must each be above the
        // one before.
        if !self.keys[first..].windows(2).all(|pair| pair[0] < pair[1]) {
            return Err(Error::Unsupported("two orders share a key".into()));
        }
        self.runs.push(OrderRun {
            lowest_key,
            highest_key,
            worker: 0,
            first,
            len: self.keys.len() - first,
        });
        Ok(())
    }
}

/// The orders kept, by all the workers.
struct KeptOrders {
    /// In key order.
    runs: Vec<OrderRun>,
    /// Per worker, as it kept them.
    keys: Vec<Vec<u32>>,
    codes: Vec<Vec<u8>>,
}

/// Adds up, per nation code, the revenue of the line items of the kept
/// orders whose supplier is of the order's customer's nation.
struct LineItemConsumer {
    order_key: usize,
    supplier_key: usize,
    price: usize,
    discount: usize,
    /// One, in the discount's smallest units.
    whole_share: i64,
    orders: Arc<KeptOrders>,
    supplier_codes: Arc<CodeByKey>,
    /// By code: the revenue, in the smallest units of a price times those
    /// of a discount, and how many line items it is from.
    revenues: Vec<i128>,
    line_counts: Vec<u64>,
    /// The kept orders with a key in a row group's range: which run they
    /// are of, and from which to which of the run's.
    order_spans: Vec<(usize, usize, usize)>,
    /// The kept orders of a row group's range: their keys, their codes, and
    /// the first row and the count of each one's line items.
    wanted_keys: Vec<u32>,
    wanted_codes: Vec<u8>,
    found_lines: Vec<(u32, u32)>,
    /// The rows of the line items of the kept orders, and their suppliers'
    /// keys.
    line_rows: Vec<usize>,
    line_codes: Vec<u8>,
    supplier_keys: Vec<u32>,
    /// Those whose supplier's code is the order's.
    matched_rows: Vec<usize>,
    matched_codes: Vec<u8>,
    prices: Vec<u32>,
}

impl RowGroupConsumer for LineItemConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        if rows == 0 {
            return Ok(());
        }
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.order_key)?;
        if !(0..1 << 31).contains(&highest_key.wrapping_sub(lowest_key)) {
            return Err(Error::Unsupported(
                "a row group's order keys span more than 31 bits".into(),
            ));
        }
        let orders = Arc::clone(&self.orders);
        // The kept orders with a key in the row group's range: of which
        // run, and which of the run's.
        self.order_spans.clear();
        let mut order_count = 0;
        let first_run = orders
            .runs
            .partition_point(|run| run.highest_key < lowest_key);
        for (run_index, run) in orders.runs.iter().enumerate().skip(first_run) {
            if run.lowest_key > highest_key {
                break;
            }
            let run_keys = &orders.keys[run.worker][run.first..run.first + run.len];
            let from =
                run_keys.partition_point(|key| run.lowest_key + i64::from(*key) < lowest_key);
            let to =
                run_keys.partition_point(|key| run.lowest_key + i64::from(*key) <= highest_key);
            self.order_spans.push((run_index, from, to));
            order_count += to - from;
        }
        if order_count == 0 {
            return Ok(());
        }
        let supplier_chunk = row_group.column(self.supplier_key)?;
        let price_chunk = row_group.column(self.price)?;
        // The kept orders' keys, as the row group's keys are handled, and
        // their codes.
        self.wanted_keys.clear();
        self.wanted_codes.clear();
        for (run_index, from, to) in &self.order_spans {
            let run = &orders.runs[*run_index];
            let shift = (run.lowest_key - lowest_key) as u32;
            let run_keys = &orders.keys[run.worker][run.first + from..run.first + to];
            self.wanted_keys
                .extend(run_keys.iter().map(|key| key.wrapping_add(shift)));
            self.wanted_codes
                .extend_from_slice(&orders.codes[run.worker][run.first + from..run.first + to]);
        }
        self.found_lines.resize(self.wanted_keys.len(), (0, 0));
        AscendingKeys::find_rows(
            row_group.column(self.order_key)?,
            lowest_key,
            &self.wanted_keys,
            &mut self.found_lines,
        )?;
        // A row and the order's code for each line item of a kept order,
        // written eight at a time: few orders have more.
        self.line_rows.resize(rows + 8, 0);
        self.line_codes.resize(rows + 8, 0);
        let mut line_count_so_far = 0;
        for ((first_row, line_count), code) in self.found_lines.iter().zip(&self.wanted_codes) {
            let (first_row, line_count) = (*first_row as usize, *line_count as usize);
            let line_rows = &mut self.line_rows[line_count_so_far..];
            let line_codes = &mut self.line_codes[line_count_so_far..];
            for place in 0..8 {
                line_rows[place] = first_row + place;
                line_codes[place] = *code;
            }
            for place in 8..line_count {
                line_rows[place] = first_row + place;
                line_codes[place] = *code;
            }
            line_count_so_far += line_count;
        }
        if line_count_so_far == 0 {
            return Ok(());
        }
        let line_rows = &self.line_rows[..line_count_so_far];

        let (lowest_supplier, highest_supplier) =
            row_group.read_integer_bounds(self.supplier_key)?;
        if lowest_supplier < 0 || highest_supplier > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a supplier key does not fit 32 bits".into(),
            ));
        }
        // The suppliers' keys of the kept orders' line items only.
        self.supplier_keys.clear();
        DeltaReader::new(supplier_chunk)?.read_u32_rows(line_rows, &mut self.supplier_keys);
        // A line item counts when its supplier's code is its order's,
        // which is never zero.
        self.matched_rows.resize(line_rows.len(), 0);
        self.matched_codes.resize(line_rows.len(), 0);
        let mut matched = 0;
        for (line, ((row, code), supplier_key)) in line_rows
            .iter()
            .zip(&self.line_codes)
            .zip(&self.supplier_keys)
            .enumerate()
        {
            if let Some(key_ahead) = self.supplier_keys.get(line + LOOKUPS_AHEAD) {
                self.supplier_codes.prefetch(*key_ahead);
            }
            self.matched_rows[matched] = *row;
            self.matched_codes[matched] = *code;
            matched += usize::from(self.supplier_codes.read(*supplier_key) == *code);
        }
        self.matched_rows.truncate(matched);
        self.matched_codes.truncate(matched);
        if self.matched_rows.is_empty() {
            return Ok(());
        }

        let (lowest_price, highest_price) = row_group.read_integer_bounds(self.price)?;
        if lowest_price < 0 || highest_price > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a price is negative or does not fit 32 bits".into(),
            ));
        }
        self.prices.clear();
        DeltaReader::new(price_chunk)?.read_u32_rows(&self.matched_rows, &mut self.prices);
        let discount_chunk = row_group.column(self.discount)?;
        let kept_shares: Vec<i64> = discount_chunk
            .read_i64_dictionary()?
            .iter()
            .map(|discount| self.whole_share - discount)
            .collect();
        let mut discounts = IndexPicker::new(discount_chunk)?;
        for row in &self.matched_rows {
            discounts.prefetch(*row);
        }
        for ((row, code), price) in self
            .matched_rows
            .iter()
            .zip(&self.matched_codes)
            .zip(&self.prices)
        {
            let kept_share = kept_shares
                .get(discounts.pick(*row) as usize)
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            let revenue = i128::from(*price) * i128::from(*kept_share);
            self.revenues[usize::from(*code)] += revenue;
            self.line_counts[usize::from(*code)] += 1;
        }
        Ok(())
    }
}

/// The statement's constants: the one a discount is taken from, the
/// region's name, the first day of the range and the day after its last.
pub fn run(context: &QueryContext<'_>, literals: &Literals) -> Result<RecordBatch, Error> {
    literals.expect(0, "1")?;
    let region_name: Arc<str> = Arc::from(literals.read_text(1));
    let first_date = literals.read_date(2)?;
    let end_date = literals.read_date(3)?;

    let (region_nations, nation_codes, line_items, kept_orders, supplier_codes) =
        std::thread::scope(|scope| {
            // The tables of many row groups are listed, and the tables of codes
            // mapped, while the nations are read.
            let regions = context.load_table("region")?;
            let nations = context.load_table("nation")?;
            let region_key = context.find_column(&regions, "r_regionkey")?;
            let region_name_column = context.find_column(&regions, "r_name")?;
            let region_keys: Vec<i64> = scan_row_groups(
                context.dispatcher,
                &regions,
                &[region_key, region_name_column],
                || RegionConsumer {
                    key: region_key,
                    name: region_name_column,
                    wanted_name: Arc::clone(&region_name),
                    keys: Vec::new(),
                },
            )?
            .into_iter()
            .flat_map(|consumer| consumer.keys)
            .collect();
            let region_keys = Arc::new(region_keys);

            let nation_key = context.find_column(&nations, "n_nationkey")?;
            let nation_region = context.find_column(&nations, "n_regionkey")?;
            let nation_name = context.find_column(&nations, "n_name")?;
            let mut region_nations: Vec<(i64, String)> = scan_row_groups(
                context.dispatcher,
                &nations,
                &[nation_key, nation_region, nation_name],
                || NationConsumer {
                    key: nation_key,
                    region: nation_region,
                    name: nation_name,
                    regions: Arc::clone(&region_keys),
                    nations: Vec::new(),
                },
            )?
            .into_iter()
            .flat_map(|consumer| consumer.nations)
            .collect();
            // A code is a nation's place here, plus one: zero is no nation of the
            // region. The rows are grouped by name, so a name is one nation's.
            region_nations.sort_unstable();
            if region_nations.len() > usize::from(CodeByKey::MAX_CODE) {
                return Err(Error::Unsupported("a region of too many nations".into()));
            }
            if region_nations.windows(2).any(|pair| pair[0].0 == pair[1].0) {
                return Err(Error::Unsupported("two nations share a key".into()));
            }
            let mut names: Vec<&str> = region_nations
                .iter()
                .map(|(_, name)| name.as_str())
                .collect();
            names.sort_unstable();
            if names.windows(2).any(|pair| pair[0] == pair[1]) {
                return Err(Error::Unsupported("two nations share a name".into()));
            }
            let nation_codes: Vec<(i64, u8)> = region_nations
                .iter()
                .enumerate()
                .map(|(place, (key, _))| (*key, place as u8 + 1))
                .collect();
            let nation_codes = Arc::new(nation_codes);

            // Only the line items ask for a supplier's code: the suppliers are
            // read while the orders are.
            let supplier_codes = scope.spawn({
                let nation_codes = Arc::clone(&nation_codes);
                move || {
                    KeyTable::list(context, "supplier", "s_suppkey", "s_nationkey")?
                        .read_codes(context, &nation_codes)
                }
            });
            let customers = KeyTable::list(context, "customer", "c_custkey", "c_nationkey")?;
            // Listing the orders' many row groups takes a while: it is done beside
            // the scan of the customers.
            let orders = scope.spawn(|| context.load_table("orders"));
            let customer_codes = customers.read_codes(context, &nation_codes)?;
            // Listing the line items' many row groups takes a processor from a
            // worker for a while, which a long scan makes up for and a short one
            // waits out: it is done beside the scan of the orders.
            let line_items = scope.spawn(|| context.load_table("lineitem"));
            let orders = orders.join().expect("listing row groups does not panic")?;
            let order_key = context.find_column(&orders, "o_orderkey")?;
            let order_customer = context.find_column(&orders, "o_custkey")?;
            let order_date = context.find_column(&orders, "o_orderdate")?;
            let consumers = scan_row_groups(
                context.dispatcher,
                &orders,
                &[order_key, order_customer, order_date],
                || OrderConsumer {
                    order_key,
                    customer_key: order_customer,
                    date: order_date,
                    first_date,
                    end_date,
                    customer_codes: Arc::clone(&customer_codes),
                    keys: Vec::new(),
                    codes: Vec::new(),
                    runs: Vec::new(),
                    customer_keys: Vec::new(),
                    marks_in_range: RowMarks::default(),
                    rows_in_range: Vec::new(),
                    coded_rows: Vec::new(),
                },
            )?;
            let mut kept_orders = KeptOrders {
                runs: Vec::new(),
                keys: Vec::with_capacity(consumers.len()),
                codes: Vec::with_capacity(consumers.len()),
            };
            for (worker, consumer) in consumers.into_iter().enumerate() {
                kept_orders.runs.extend(
                    consumer
                        .runs
                        .into_iter()
                        .map(|run| OrderRun { worker, ..run }),
                );
                kept_orders.keys.push(consumer.keys);
                kept_orders.codes.push(consumer.codes);
            }
            kept_orders.runs.sort_unstable_by_key(|run| run.lowest_key);
            if kept_orders
                .runs
                .windows(2)
                .any(|pair| pair[0].highest_key >= pair[1].lowest_key)
            {
                return Err(Error::Unsupported(
                    "two row groups of orders overlap in their keys".into(),
                ));
            }
            let supplier_codes = supplier_codes
                .join()
                .expect("a failed scan is an error, not a panic")?;
            let line_items = line_items
                .join()
                .expect("listing row groups does not panic")?;
            Ok::<_, Error>((
                region_nations,
                nation_codes,
                line_items,
                Arc::new(kept_orders),
                supplier_codes,
            ))
        })?;

    let line_order_key = context.find_column(&line_items, "l_orderkey")?;
    let line_supplier = context.find_column(&line_items, "l_suppkey")?;
    let price = context.find_column(&line_items, "l_extendedprice")?;
    let discount = context.find_column(&line_items, "l_discount")?;
    let price_scale = context.find_scale(&line_items, price)?;
    let discount_scale = context.find_scale(&line_items, discount)?;
    match context.result_columns.get(1) {
        Some((_, DataType::Decimal128(_, scale) | DataType::Decimal64(_, scale)))
            if i64::from(*scale) == i64::from(price_scale + discount_scale) => {}
        _ => {
            return Err(Error::Unsupported(
                "the revenue is not returned at the scale it is summed at".into(),
            ));
        }
    }
    let code_count = nation_codes.len() + 1;
    let consumers = scan_row_groups(
        context.dispatcher,
        &line_items,
        &[line_order_key, line_supplier, price, discount],
        || LineItemConsumer {
            order_key: line_order_key,
            supplier_key: line_supplier,
            price,
            discount,
            whole_share: 10i64.pow(discount_scale),
            orders: Arc::clone(&kept_orders),
            supplier_codes: Arc::clone(&supplier_codes),
            revenues: vec![0; code_count],
            line_counts: vec![0; code_count],
            order_spans: Vec::new(),
            wanted_keys: Vec::new(),
            wanted_codes: Vec::new(),
            found_lines: Vec::new(),
            line_rows: Vec::new(),
            line_codes: Vec::new(),
            supplier_keys: Vec::new(),
            matched_rows: Vec::new(),
            matched_codes: Vec::new(),
            prices: Vec::new(),
        },
    )?;

    // A nation none of whose line items count has no row.
    let mut rows: Vec<(i128, &str)> = Vec::new();
    for (place, (_, name)) in region_nations.iter().enumerate() {
        let code = place + 1;
        let line_count: u64 = consumers
            .iter()
            .map(|consumer| consumer.line_counts[code])
            .sum();
        if line_count > 0 {
            let revenue = consumers
                .iter()
                .map(|consumer| consumer.revenues[code])
                .sum();
            rows.push((revenue, name));
        }
    }
    rows.sort_unstable_by_key(|(revenue, _)| std::cmp::Reverse(*revenue));
    ResultValues::build_batch(
        context.result_columns,
        vec![
            ResultValues::Text(rows.iter().map(|(_, name)| name.to_string()).collect()),
            ResultValues::Decimal(rows.iter().map(|(revenue, _)| *revenue).collect()),
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_has_the_code_it_was_given_and_others_none() {
        let codes = CodeByKey::new(1000).unwrap();

        codes.set(700, 3).unwrap();

        assert_eq!(
            [
                codes.has_code(700),
                codes.has_code(701),
                codes.has_code(5000)
            ],
            [true, false, false]
        );
        assert_eq!(
            [codes.read(700), codes.read(701), codes.read(5000)],
            [3, 0, 0]
        );
    }

    #[test]
    fn keys_in_a_row_are_given_their_codes_together() {
        let codes = CodeByKey::new(400).unwrap();
        let row_codes: Vec<u8> = (0..300).map(|place| (place % 4) as u8).collect();

        codes.set_consecutive(50, &row_codes).unwrap();

        let read: Vec<u8> = (50..350).map(|key| codes.read(key)).collect();
        assert_eq!(read, row_codes);
        assert!((50..350).all(|key| codes.has_code(key) == (codes.read(key) != 0)));
        assert_eq!((codes.read(49), codes.read(350)), (0, 0));
    }

    #[test]
    fn keys_in_a_row_are_given_a_code_once() {
        let codes = CodeByKey::new(400).unwrap();
        codes.set(200, 3).unwrap();

        let set_again = codes.set_consecutive(50, &[1; 300]);

        assert!(set_again.is_err());
    }

    #[test]
    fn a_key_is_given_a_code_once() {
        let codes = CodeByKey::new(1000).unwrap();
        codes.set(700, 3).unwrap();

        let second = codes.set(700, 4);

        assert!(matches!(second, Err(Error::Unsupported(_))));
    }
}
