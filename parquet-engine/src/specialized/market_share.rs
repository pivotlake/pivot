//! The share one nation's suppliers have, year by year, of the volume sold
//! of one type of part to the customers of one region, on orders placed in
//! a range of days.
//!
//! Few line items count: those of a part of the type on an order of the
//! range by a customer of the region. Nothing is hashed or joined:
//!
//! - The customers of the region are a bit a key, the parts of the type a
//!   bit a key, and a supplier's nation four bits under its key.
//! - The orders are read for their date; of those in range, the customer is
//!   asked about, and the orders of the region's customers are kept with
//!   their year: their keys, in key order.
//! - The line items are stored by order key, so the line items of the kept
//!   orders are found in one walk over a row group's keys. Their parts are
//!   asked about, and the few of the type give their supplier, price and
//!   discount.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::DataType;

use super::ascending::AscendingKeys;
use super::columns::{ByteArrayChunk, DeltaReader, IndexPicker, IndexReader};
use super::index_set::{IndexFlags, RowMarks};
use super::local_suppliers::{CodeByKey, KeptOrders, KeyTable, OrderRun};
use super::result::ResultValues;
use super::scan::{RowGroupConsumer, RowGroupPages, scan_row_groups};
use super::surplus_suppliers::KeySet;
use super::{Error, Literals, QueryContext};

pub const STATEMENT: &str = include_str!("statements/market_share.sql");

/// How many lookups ahead of the one being made a table's memory is asked
/// for.
const LOOKUPS_AHEAD: usize = 32;

/// The code of a supplier of the nation whose share is asked for, and of
/// one of any other nation.
const NAMED_NATION: u8 = 2;
const OTHER_NATION: u8 = 1;

/// Reads the key and name of the regions.
struct RegionConsumer {
    key: usize,
    name: usize,
    regions: Vec<(i64, Vec<u8>)>,
}

impl RowGroupConsumer for RegionConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let mut keys = vec![0i64; row_group.row_count()];
        DeltaReader::new(row_group.column(self.key)?)?.read(&mut keys);
        let names = ByteArrayChunk::read(row_group.column(self.name)?)?;
        for (row, key) in keys.into_iter().enumerate() {
            self.regions.push((key, names.read_value(row).to_vec()));
        }
        Ok(())
    }
}

/// Reads the key, region and name of the nations.
struct NationConsumer {
    key: usize,
    region: usize,
    name: usize,
    nations: Vec<(i64, i64, Vec<u8>)>,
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
            self.nations
                .push((key, region, names.read_value(row).to_vec()));
        }
        Ok(())
    }
}

/// Puts the parts of a given type in a set.
struct PartConsumer {
    key: usize,
    part_type: usize,
    wanted_type: Arc<str>,
    parts: Arc<KeySet>,
    keys: Vec<u32>,
    type_indices: Vec<u16>,
}

impl RowGroupConsumer for PartConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        let type_chunk = row_group.column(self.part_type)?;
        let is_index_wanted: Vec<bool> = type_chunk
            .read_byte_array_dictionary()?
            .iter()
            .map(|part_type| *part_type == self.wanted_type.as_bytes())
            .collect();
        if !is_index_wanted.contains(&true) {
            return Ok(());
        }
        self.type_indices.resize(rows, 0);
        IndexReader::new(type_chunk, 16)?.read(&mut self.type_indices);
        self.keys.resize(rows, 0);
        DeltaReader::new(row_group.column(self.key)?)?.read_u32(&mut self.keys);
        for (key, type_index) in self.keys.iter().zip(&self.type_indices) {
            let is_wanted = is_index_wanted
                .get(usize::from(*type_index))
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            if *is_wanted {
                self.parts.insert(*key)?;
            }
        }
        Ok(())
    }
}

/// Keeps the orders placed in the range of days by a customer of the
/// region, each with its year.
struct OrderConsumer {
    order_key: usize,
    customer_key: usize,
    date: usize,
    /// The first and the last day of the range, in days since 1970-01-01.
    first_date: i32,
    last_date: i32,
    /// The first day of each year after the range's first, up to the
    /// range's last: a day's code is one more than how many of them are
    /// not after it.
    later_year_starts: Arc<Vec<i32>>,
    region_customers: Arc<CodeByKey>,
    /// Of every order kept, row group after row group and in key order
    /// within one: its key, as its distance from its row group's lowest,
    /// and its year's code.
    keys: Vec<u32>,
    codes: Vec<u8>,
    runs: Vec<OrderRun>,
    /// The customer's key of each row in range.
    customer_keys: Vec<u32>,
    marks_in_range: RowMarks,
    /// The rows in range of a customer of the region, at the front.
    kept_rows: Vec<u32>,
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
            .map(|date| (self.first_date..=self.last_date).contains(date))
            .collect();
        IndexReader::new(date_chunk, 16)?.mark_members(
            &IndexFlags::new(&is_date_in_range),
            rows,
            &mut self.marks_in_range,
        )?;
        if self.marks_in_range.count_rows() == 0 {
            return Ok(());
        }

        let (lowest_customer, highest_customer) =
            row_group.read_integer_bounds(self.customer_key)?;
        if lowest_customer < 0 || highest_customer > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a customer key does not fit 32 bits".into(),
            ));
        }
        self.customer_keys.resize(rows, 0);
        DeltaReader::new(row_group.column(self.customer_key)?)?.read_u32(&mut self.customer_keys);
        // A row in range is written where the next one kept goes, and
        // stays only if its customer is of the region.
        let customer_keys = &self.customer_keys[..];
        let region_customers = &*self.region_customers;
        if self.kept_rows.len() < rows {
            self.kept_rows.resize(rows, 0);
        }
        let kept_rows = &mut self.kept_rows[..];
        let mut kept = 0;
        self.marks_in_range.visit_rows(|row| {
            kept_rows[kept] = row;
            kept += usize::from(region_customers.has_code(customer_keys[row as usize]));
        });
        if kept == 0 {
            return Ok(());
        }

        let code_of_date_index: Vec<u8> = dates
            .iter()
            .map(|date| {
                1 + self
                    .later_year_starts
                    .partition_point(|year_start| year_start <= date) as u8
            })
            .collect();
        let mut date_indices = IndexPicker::new(date_chunk)?;
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.order_key)?;
        let mut keys = AscendingKeys::new(row_group.column(self.order_key)?, lowest_key)?;
        let first = self.keys.len();
        for row in &self.kept_rows[..kept] {
            let row = *row as usize;
            let code = code_of_date_index
                .get(date_indices.pick(row) as usize)
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            self.codes.push(*code);
            self.keys.push(keys.read_at(row)?);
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

/// Adds up, per year code, the volume of the line items of the kept orders
/// whose part is of the type: all of it, and that of the named nation's
/// suppliers.
struct LineItemConsumer {
    order_key: usize,
    part_key: usize,
    supplier_key: usize,
    price: usize,
    discount: usize,
    /// One, in the discount's smallest units.
    whole_share: i64,
    orders: Arc<KeptOrders>,
    parts: Arc<KeySet>,
    supplier_codes: Arc<CodeByKey>,
    /// By year code: the volume, in the smallest units of a price times
    /// those of a discount, the part of it from the named nation's
    /// suppliers, and how many line items it is from.
    volumes: Vec<i128>,
    nation_volumes: Vec<i128>,
    line_counts: Vec<u64>,
    /// The kept orders with a key in a row group's range: which run they
    /// are of, and from which to which of the run's.
    order_spans: Vec<(usize, usize, usize)>,
    /// The kept orders of a row group's range: their keys, their codes, and
    /// the first row and the count of each one's line items.
    wanted_keys: Vec<u32>,
    wanted_codes: Vec<u8>,
    found_lines: Vec<(u32, u32)>,
    /// The rows of the line items of the kept orders, their orders' codes
    /// and their parts' keys.
    line_rows: Vec<usize>,
    line_codes: Vec<u8>,
    part_keys: Vec<u32>,
    /// Those whose part is of the type.
    matched_rows: Vec<usize>,
    matched_codes: Vec<u8>,
    supplier_keys: Vec<u32>,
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

        for column in [self.part_key, self.supplier_key, self.price] {
            let (lowest, highest) = row_group.read_integer_bounds(column)?;
            if lowest < 0 || highest > i64::from(u32::MAX) {
                return Err(Error::Unsupported(
                    "a key or a price is negative or does not fit 32 bits".into(),
                ));
            }
        }
        // The parts' keys of the kept orders' line items only.
        self.part_keys.clear();
        DeltaReader::new(row_group.column(self.part_key)?)?
            .read_u32_rows(line_rows, &mut self.part_keys);
        self.matched_rows.resize(line_rows.len(), 0);
        self.matched_codes.resize(line_rows.len(), 0);
        let mut matched = 0;
        for (line, ((row, code), part_key)) in line_rows
            .iter()
            .zip(&self.line_codes)
            .zip(&self.part_keys)
            .enumerate()
        {
            if let Some(key_ahead) = self.part_keys.get(line + LOOKUPS_AHEAD) {
                self.parts.prefetch(*key_ahead);
            }
            self.matched_rows[matched] = *row;
            self.matched_codes[matched] = *code;
            matched += usize::from(self.parts.contains(*part_key));
        }
        self.matched_rows.truncate(matched);
        self.matched_codes.truncate(matched);
        if self.matched_rows.is_empty() {
            return Ok(());
        }

        self.supplier_keys.clear();
        DeltaReader::new(row_group.column(self.supplier_key)?)?
            .read_u32_rows(&self.matched_rows, &mut self.supplier_keys);
        self.prices.clear();
        DeltaReader::new(row_group.column(self.price)?)?
            .read_u32_rows(&self.matched_rows, &mut self.prices);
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
        for (((row, code), supplier_key), price) in self
            .matched_rows
            .iter()
            .zip(&self.matched_codes)
            .zip(&self.supplier_keys)
            .zip(&self.prices)
        {
            // A line item of a supplier that is not there counts for
            // nothing.
            let supplier_code = self.supplier_codes.read(*supplier_key);
            if supplier_code == 0 {
                continue;
            }
            let kept_share = kept_shares
                .get(discounts.pick(*row) as usize)
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            let volume = i128::from(*price) * i128::from(*kept_share);
            self.volumes[usize::from(*code)] += volume;
            if supplier_code == NAMED_NATION {
                self.nation_volumes[usize::from(*code)] += volume;
            }
            self.line_counts[usize::from(*code)] += 1;
        }
        Ok(())
    }
}

/// The statement's constants: the nation's name, the zero another nation's
/// volume counts as, the one a discount is taken from, the region's name,
/// the first and the last day of the range, and the type of part.
pub fn run(context: &QueryContext<'_>, literals: &Literals) -> Result<RecordBatch, Error> {
    let nation_name = literals.read_text(0);
    literals.expect(1, "0")?;
    literals.expect(2, "1")?;
    let region_name = literals.read_text(3);
    let first_date = literals.read_date(4)?;
    let last_date = literals.read_date(5)?;
    let part_type: Arc<str> = Arc::from(literals.read_text(6));
    let read_year = |index: usize| -> Result<i32, Error> {
        let date = literals.read_text(index);
        date.split('-')
            .next()
            .and_then(|year| year.parse().ok())
            .ok_or_else(|| Error::Unsupported(format!("{date} is not a date")))
    };
    let (first_year, last_year) = (read_year(4)?, read_year(5)?);
    if last_year < first_year || last_year - first_year >= i32::from(CodeByKey::MAX_CODE) {
        return Err(Error::Unsupported(
            "a range of no days or of too many years".into(),
        ));
    }
    let later_year_starts: Arc<Vec<i32>> = Arc::new(
        (first_year + 1..=last_year)
            .map(|year| Literals::count_days_to_date(year, 1, 1))
            .collect(),
    );

    let (line_items, kept_orders, supplier_codes, named_parts) = std::thread::scope(|scope| {
        // Listing the many row groups of the large tables takes a
        // while: it is done beside the scans of the small ones.
        let line_items = scope.spawn(|| context.load_table("lineitem"));
        let orders = scope.spawn(|| context.load_table("orders"));
        let named_parts = scope.spawn(|| {
            let parts = context.load_table("part")?;
            let part_key = context.find_column(&parts, "p_partkey")?;
            let part_type_column = context.find_column(&parts, "p_type")?;
            let named_parts = Arc::new(KeySet::new_for_keys_of(&parts, part_key)?);
            scan_row_groups(
                context.dispatcher,
                &parts,
                &[part_key, part_type_column],
                || PartConsumer {
                    key: part_key,
                    part_type: part_type_column,
                    wanted_type: Arc::clone(&part_type),
                    parts: Arc::clone(&named_parts),
                    keys: Vec::new(),
                    type_indices: Vec::new(),
                },
            )?;
            Ok::<_, Error>(named_parts)
        });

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
                regions: Vec::new(),
            },
        )?
        .into_iter()
        .flat_map(|consumer| consumer.regions)
        .filter(|(_, name)| name == region_name.as_bytes())
        .map(|(key, _)| key)
        .collect();
        let nation_key = context.find_column(&nations, "n_nationkey")?;
        let nation_region = context.find_column(&nations, "n_regionkey")?;
        let nation_name_column = context.find_column(&nations, "n_name")?;
        let mut all_nations: Vec<(i64, i64, Vec<u8>)> = scan_row_groups(
            context.dispatcher,
            &nations,
            &[nation_key, nation_region, nation_name_column],
            || NationConsumer {
                key: nation_key,
                region: nation_region,
                name: nation_name_column,
                nations: Vec::new(),
            },
        )?
        .into_iter()
        .flat_map(|consumer| consumer.nations)
        .collect();
        all_nations.sort_unstable();
        if all_nations.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(Error::Unsupported("two nations share a key".into()));
        }
        // A customer is of the region or not; a supplier is of the
        // named nation or of another.
        let customer_nation_codes: Vec<(i64, u8)> = all_nations
            .iter()
            .filter(|(_, region, _)| region_keys.contains(region))
            .map(|(key, _, _)| (*key, OTHER_NATION))
            .collect();
        let supplier_nation_codes: Vec<(i64, u8)> = all_nations
            .iter()
            .map(|(key, _, name)| {
                let is_named = name == nation_name.as_bytes();
                (*key, if is_named { NAMED_NATION } else { OTHER_NATION })
            })
            .collect();
        let customer_nation_codes = Arc::new(customer_nation_codes);
        let supplier_nation_codes = Arc::new(supplier_nation_codes);

        // Only the line items ask for a supplier's code: the suppliers
        // are read while the orders are.
        let supplier_codes = scope.spawn(move || {
            KeyTable::list(context, "supplier", "s_suppkey", "s_nationkey")?
                .read_codes(context, &supplier_nation_codes)
        });
        let region_customers = KeyTable::list(context, "customer", "c_custkey", "c_nationkey")?
            .read_codes(context, &customer_nation_codes)?;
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
                last_date,
                later_year_starts: Arc::clone(&later_year_starts),
                region_customers: Arc::clone(&region_customers),
                keys: Vec::new(),
                codes: Vec::new(),
                runs: Vec::new(),
                customer_keys: Vec::new(),
                marks_in_range: RowMarks::default(),
                kept_rows: Vec::new(),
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
        let named_parts = named_parts
            .join()
            .expect("a failed scan is an error, not a panic")?;
        let line_items = line_items
            .join()
            .expect("listing row groups does not panic")?;
        Ok::<_, Error>((
            line_items,
            Arc::new(kept_orders),
            supplier_codes,
            named_parts,
        ))
    })?;

    let line_order_key = context.find_column(&line_items, "l_orderkey")?;
    let line_part = context.find_column(&line_items, "l_partkey")?;
    let line_supplier = context.find_column(&line_items, "l_suppkey")?;
    let price = context.find_column(&line_items, "l_extendedprice")?;
    let discount = context.find_column(&line_items, "l_discount")?;
    let discount_scale = context.find_scale(&line_items, discount)?;
    let code_count = (last_year - first_year) as usize + 2;
    let consumers = scan_row_groups(
        context.dispatcher,
        &line_items,
        &[line_order_key, line_part, line_supplier, price, discount],
        || LineItemConsumer {
            order_key: line_order_key,
            part_key: line_part,
            supplier_key: line_supplier,
            price,
            discount,
            whole_share: 10i64.pow(discount_scale),
            orders: Arc::clone(&kept_orders),
            parts: Arc::clone(&named_parts),
            supplier_codes: Arc::clone(&supplier_codes),
            volumes: vec![0; code_count],
            nation_volumes: vec![0; code_count],
            line_counts: vec![0; code_count],
            order_spans: Vec::new(),
            wanted_keys: Vec::new(),
            wanted_codes: Vec::new(),
            found_lines: Vec::new(),
            line_rows: Vec::new(),
            line_codes: Vec::new(),
            part_keys: Vec::new(),
            matched_rows: Vec::new(),
            matched_codes: Vec::new(),
            supplier_keys: Vec::new(),
            prices: Vec::new(),
        },
    )?;

    // Each sum becomes a floating-point number of whole units before the
    // two are divided.
    let price_scale = context.find_scale(&line_items, price)?;
    let volume_units = 10f64.powi((price_scale + discount_scale) as i32);
    // A year none of whose line items count has no row.
    let mut years = Vec::new();
    let mut shares = Vec::new();
    for code in 1..code_count {
        let line_count: u64 = consumers
            .iter()
            .map(|consumer| consumer.line_counts[code])
            .sum();
        if line_count == 0 {
            continue;
        }
        let volume: i128 = consumers
            .iter()
            .map(|consumer| consumer.volumes[code])
            .sum();
        let nation_volume: i128 = consumers
            .iter()
            .map(|consumer| consumer.nation_volumes[code])
            .sum();
        if volume == 0 {
            return Err(Error::Unsupported("a year of no volume".into()));
        }
        years.push(i64::from(first_year) + code as i64 - 1);
        shares.push((nation_volume as f64 / volume_units) / (volume as f64 / volume_units));
    }
    match context.result_columns.get(1) {
        Some((_, DataType::Float64)) => {}
        _ => {
            return Err(Error::Unsupported(
                "the share is not returned as a floating-point number".into(),
            ));
        }
    }
    ResultValues::build_batch(
        context.result_columns,
        vec![ResultValues::Int64(years), ResultValues::Float64(shares)],
    )
}
