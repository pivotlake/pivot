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
//! - The line items are stored by order key, so the line items of a kept
//!   order are found by seeking its key in the row group's keys. Their
//!   suppliers' codes are looked up, and the few line items whose code is
//!   the order's give their price and discount.
//!
//! Most customers and suppliers are of no nation of the region, so a lookup
//! first asks a table of one bit a key whether there is a code at all.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::RecordBatch;
use arrow_schema::DataType;

use super::ascending::AscendingKeys;
use super::bits::prefetch_at;
use super::columns::{ByteArrayChunk, DeltaReader, IndexPicker, IndexReader};
use super::delta::DeltaDirectory;
use super::huge::HugeWords;
use super::index_set::IndexSet;
use super::result::ResultValues;
use super::scan::{RowGroupConsumer, RowGroupPages, scan_row_groups};
use super::{Error, Literals, QueryContext};

pub const STATEMENT: &str = include_str!("statements/local_suppliers.sql");

/// A multiple of the longest run of bit-packed indices a page holds under
/// one header (63 groups of 8), so a column of full runs is unpacked in whole
/// runs.
const BATCH_ROWS: usize = 4 * 504;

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

/// A code of one byte under every key up to the largest: zero until set.
/// Most keys have none, and which do is kept a bit a key as well: an eighth
/// of the memory to ask "has it one", so more of the answers are at hand.
struct CodeByKey {
    codes: HugeWords,
    /// Bit `key % 64` of word `key / 64` is set for a key with a code.
    coded: HugeWords,
}

impl CodeByKey {
    fn new(largest_key: u32) -> Result<Self, Error> {
        Ok(Self {
            codes: HugeWords::new(largest_key as usize / 8 + 1)?,
            coded: HugeWords::new(largest_key as usize / 64 + 1)?,
        })
    }

    /// Puts `code`, which is not zero, under `key`. Fails for a key that
    /// has a code already.
    fn set(&self, key: u32, code: u8) -> Result<(), Error> {
        let code_before = self
            .codes
            .as_bytes()
            .get(key as usize)
            .ok_or_else(|| Error::Unsupported("a key above its table's largest".into()))?
            .swap(code, Ordering::Relaxed);
        if code_before != 0 {
            return Err(Error::Unsupported("two rows share a key".into()));
        }
        self.coded.as_slice()[key as usize / 64].fetch_or(1 << (key % 64), Ordering::Relaxed);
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
        match self.codes.as_bytes().get(key as usize) {
            Some(code) => code.load(Ordering::Relaxed),
            None => 0,
        }
    }

    #[inline(always)]
    fn prefetch_whether_coded(&self, key: u32) {
        prefetch_at(self.coded.as_slice(), key as usize / 64);
    }

    #[inline(always)]
    fn prefetch(&self, key: u32) {
        prefetch_at(self.codes.as_bytes(), key as usize);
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
        for (key, nation_index) in self.keys.iter().zip(&self.nation_indices) {
            let code = *code_of_index
                .get(usize::from(*nation_index))
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            if code != 0 {
                self.codes.set(*key, code)?;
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
    customer_keys: Vec<u32>,
    /// Bit `row % 16` of mask `row / 16` is set for an order placed in the
    /// range of days.
    in_range_masks: Vec<u16>,
    rows_in_range: Vec<u32>,
    /// Of the rows in range, those of a customer with a code.
    coded_rows: Vec<u32>,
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
        let dates_in_range = IndexSet::new(&is_date_in_range);
        self.in_range_masks.clear();
        self.in_range_masks.resize(rows.div_ceil(64) * 4, 0);
        let mut date_reader = IndexReader::new(date_chunk, 16)?;
        let mut date_indices = [0u16; BATCH_ROWS];
        let mut batch_start = 0;
        while batch_start < rows {
            let count = (rows - batch_start).min(BATCH_ROWS);
            let date_indices = &mut date_indices[..count];
            date_reader.read(date_indices);
            let largest_index = date_indices.iter().fold(0u16, |a, &b| a.max(b));
            if usize::from(largest_index) >= dates.len() {
                return Err(Error::Unsupported(
                    "an index points past its dictionary".into(),
                ));
            }
            dates_in_range.mark_members(date_indices, &mut self.in_range_masks[batch_start / 16..]);
            batch_start += count;
        }
        self.rows_in_range.resize(rows, 0);
        let mut in_range_count = 0;
        for (word, masks) in self.in_range_masks.chunks_exact(4).enumerate() {
            let mut in_range = u64::from(masks[0])
                | u64::from(masks[1]) << 16
                | u64::from(masks[2]) << 32
                | u64::from(masks[3]) << 48;
            while in_range != 0 {
                self.rows_in_range[in_range_count] = (word * 64) as u32 + in_range.trailing_zeros();
                in_range_count += 1;
                in_range &= in_range - 1;
            }
        }
        if in_range_count == 0 {
            return Ok(());
        }
        let rows_in_range = &self.rows_in_range[..in_range_count];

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
        for (place, row) in rows_in_range.iter().enumerate() {
            if let Some(row_ahead) = rows_in_range.get(place + LOOKUPS_AHEAD) {
                self.customer_codes
                    .prefetch_whether_coded(self.customer_keys[*row_ahead as usize]);
            }
            if self
                .customer_codes
                .has_code(self.customer_keys[*row as usize])
            {
                self.coded_rows.push(*row);
            }
        }
        for (place, row) in self.coded_rows.iter().enumerate() {
            if let Some(row_ahead) = self.coded_rows.get(place + LOOKUPS_AHEAD) {
                self.customer_codes
                    .prefetch(self.customer_keys[*row_ahead as usize]);
            }
            self.keys.push(keys.read_at(*row as usize)?);
            self.codes
                .push(self.customer_codes.read(self.customer_keys[*row as usize]));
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
    /// The first row, the count and the code of the line items of each
    /// kept order.
    order_lines: Vec<(u32, u32, u8)>,
    order_spans: Vec<(usize, usize, usize)>,
    /// The row and the order's code of each line item of a kept order, and
    /// its supplier's key.
    lines: Vec<(u32, u8)>,
    supplier_keys: Vec<u32>,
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
        let mut keys = AscendingKeys::new(row_group.column(self.order_key)?, lowest_key)?;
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
        self.order_lines.clear();
        for (run_index, from, to) in &self.order_spans {
            let run = &orders.runs[*run_index];
            let run_keys = &orders.keys[run.worker][run.first + from..run.first + to];
            let run_codes = &orders.codes[run.worker][run.first + from..run.first + to];
            for (key, code) in run_keys.iter().zip(run_codes) {
                let key = run.lowest_key + i64::from(*key);
                let (first_row, line_count) = keys.seek((key - lowest_key) as u32)?;
                if line_count > 0 {
                    self.order_lines
                        .push((first_row as u32, line_count as u32, *code));
                }
            }
        }
        if self.order_lines.is_empty() {
            return Ok(());
        }

        let (lowest_supplier, highest_supplier) =
            row_group.read_integer_bounds(self.supplier_key)?;
        if lowest_supplier < 0 || highest_supplier > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a supplier key does not fit 32 bits".into(),
            ));
        }
        // The suppliers' keys of the whole row group: decoding them all is
        // less work than finding the kept orders' among their differences.
        self.supplier_keys.resize(rows, 0);
        DeltaReader::new(supplier_chunk)?.read_u32(&mut self.supplier_keys);
        self.lines.clear();
        for (first_row, line_count, code) in &self.order_lines {
            self.lines
                .extend((*first_row..first_row + line_count).map(|row| (row, *code)));
        }
        // Most suppliers are of no nation of the region: which lines' are
        // is asked first, a bit each, and only their codes are read.
        let mut coded = 0;
        for place in 0..self.lines.len() {
            if let Some((row_ahead, _)) = self.lines.get(place + LOOKUPS_AHEAD) {
                self.supplier_codes
                    .prefetch_whether_coded(self.supplier_keys[*row_ahead as usize]);
            }
            let (row, code) = self.lines[place];
            self.lines[coded] = (row, code);
            coded += usize::from(
                self.supplier_codes
                    .has_code(self.supplier_keys[row as usize]),
            );
        }
        self.lines.truncate(coded);
        let mut kept = 0;
        for place in 0..self.lines.len() {
            if let Some((row_ahead, _)) = self.lines.get(place + LOOKUPS_AHEAD) {
                self.supplier_codes
                    .prefetch(self.supplier_keys[*row_ahead as usize]);
            }
            let (row, code) = self.lines[place];
            self.lines[kept] = (row, code);
            kept += usize::from(self.supplier_codes.read(self.supplier_keys[row as usize]) == code);
        }
        self.lines.truncate(kept);
        if self.lines.is_empty() {
            return Ok(());
        }

        let (lowest_price, highest_price) = row_group.read_integer_bounds(self.price)?;
        if lowest_price < 0 || highest_price > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a price is negative or does not fit 32 bits".into(),
            ));
        }
        let prices = DeltaDirectory::new(price_chunk)?;
        let discount_chunk = row_group.column(self.discount)?;
        let kept_shares: Vec<i64> = discount_chunk
            .read_i64_dictionary()?
            .iter()
            .map(|discount| self.whole_share - discount)
            .collect();
        let mut discounts = IndexPicker::new(discount_chunk)?;
        for (row, _) in &self.lines {
            discounts.prefetch(*row as usize);
        }
        for (row, code) in &self.lines {
            let kept_share = kept_shares
                .get(discounts.pick(*row as usize) as usize)
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            let mut price = [0u32];
            prices.read_u32(*row as usize, &mut price);
            let revenue = i128::from(price[0]) * i128::from(*kept_share);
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

    let regions = context.load_table("region")?;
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

    let nations = context.load_table("nation")?;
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
    if region_nations.len() > usize::from(u8::MAX) {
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

    let read_codes = |table: &str, key: &str, nation: &str| {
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
        let codes = Arc::new(CodeByKey::new(largest_key as u32)?);
        scan_row_groups(context.dispatcher, &table, &[key, nation], || {
            NationCodeConsumer {
                key,
                nation,
                nation_codes: Arc::clone(&nation_codes),
                codes: Arc::clone(&codes),
                keys: Vec::new(),
                nation_indices: Vec::new(),
            }
        })?;
        Ok(codes)
    };
    // The line items' row groups are listed while the other tables are read.
    let (line_items, orders_read, supplier_codes) = std::thread::scope(|scope| {
        let line_items = scope.spawn(|| context.load_table("lineitem"));
        // Only the line items ask for a supplier's code: the suppliers are
        // read while the orders are.
        let supplier_codes = scope.spawn(|| read_codes("supplier", "s_suppkey", "s_nationkey"));
        let read_orders = || {
            let customer_codes = read_codes("customer", "c_custkey", "c_nationkey")?;

            let orders = context.load_table("orders")?;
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
                    in_range_masks: Vec::new(),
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
            Ok(kept_orders)
        };
        let orders_read = read_orders();
        let supplier_codes = supplier_codes
            .join()
            .expect("a failed scan is an error, not a panic");
        let line_items = line_items
            .join()
            .expect("listing row groups does not panic");
        (line_items, orders_read, supplier_codes)
    });
    let kept_orders = orders_read?;
    let supplier_codes = supplier_codes?;
    let kept_orders = Arc::new(kept_orders);
    let line_items = line_items?;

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
            order_lines: Vec::new(),
            order_spans: Vec::new(),
            lines: Vec::new(),
            supplier_keys: Vec::new(),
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
    fn a_key_is_given_a_code_once() {
        let codes = CodeByKey::new(1000).unwrap();
        codes.set(700, 3).unwrap();

        let second = codes.set(700, 4);

        assert!(matches!(second, Err(Error::Unsupported(_))));
    }
}
