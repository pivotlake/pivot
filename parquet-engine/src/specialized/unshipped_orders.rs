//! The orders of one market segment that were placed before a day and have
//! line items shipped after a day: the few with the most revenue from those
//! line items.
//!
//! Only a few orders are wanted, the best by revenue, and every step leans
//! on that:
//!
//! - An order's revenue is at most the sum of its line items' prices. Line
//!   items are stored in order of their order key, so an order's line items
//!   lie in a row and, when no order has more than seven, inside the eight
//!   rows from the even row the order starts at or after. The prices are
//!   decoded and every such eight added up; only where they reach what the
//!   best orders found so far bring in is an order looked at: its date
//!   looked up, its ship dates and discounts picked out of their pages.
//! - Which segment an order's customer is in is looked up last, for the
//!   best orders only and best first, until enough of them are of the
//!   segment. The customers are never scanned, and the orders' customer
//!   keys never decoded.
//!
//! The orders are read first, for their date alone: a bit per order, and a
//! directory of each row group's keys to find an order's bit by.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::DataType;

use super::ascending::{AscendingKeys, KeyDirectory};
use super::bits::{HEAVY_BLOCK, HEAVY_SPAN, mark_heavy_pairs};
use super::columns::{DeltaReader, IndexPicker, IndexReader};
use super::index_set::IndexSet;
use super::result::ResultValues;
use super::scan::{RowGroupConsumer, RowGroupPages, scan_row_groups, scan_some_row_groups};
use super::{Error, Literals, QueryContext};

pub const STATEMENT: &str = include_str!("statements/unshipped_orders.sql");

/// A multiple of the longest run of bit-packed indices a page holds under
/// one header (63 groups of 8), so a column of full runs is unpacked in whole
/// runs.
const BATCH_ROWS: usize = 4 * 504;

/// How many times the orders asked for are kept of the best: the customers
/// of most of them turn out to be of another segment.
const KEPT_PER_ORDER_ASKED: usize = 25;

/// How many threads give back the memory of the orders' row groups.
const RUN_DROPPING_THREADS: usize = 16;

/// How many times the orders asked for have their customers looked up at a
/// time.
const LOOKED_UP_PER_ORDER_ASKED: usize = 8;

/// One row group of orders: which of them were placed early enough, and
/// their keys, to find an order's row by.
struct OrderRun {
    row_group_index: usize,
    lowest_key: i64,
    highest_key: i64,
    keys: KeyDirectory,
    /// Bit `row % 16` of mask `row / 16` is set for an order placed early
    /// enough.
    is_early: Vec<u16>,
}

/// Notes which orders were placed before the day.
struct OrderDateConsumer {
    order_key: usize,
    date: usize,
    /// The day the orders are placed before, in days since 1970-01-01.
    end_date: i32,
    runs: Vec<OrderRun>,
}

impl RowGroupConsumer for OrderDateConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        if rows == 0 {
            return Ok(());
        }
        let date_chunk = row_group.column(self.date)?;
        let dates = date_chunk.read_i32_dictionary()?;
        let is_early_date: Vec<bool> = dates.iter().map(|date| *date < self.end_date).collect();
        let early_dates = IndexSet::new(&is_early_date);
        let mut is_early = vec![0u16; rows.div_ceil(16)];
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
            early_dates.mark_members(date_indices, &mut is_early[batch_start / 16..]);
            batch_start += count;
        }

        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.order_key)?;
        if !(0..1 << 31).contains(&highest_key.wrapping_sub(lowest_key)) {
            return Err(Error::Unsupported(
                "a row group's order keys span more than 31 bits".into(),
            ));
        }
        self.runs.push(OrderRun {
            row_group_index: row_group.row_group_index(),
            lowest_key,
            highest_key,
            keys: KeyDirectory::from_pages(
                AscendingKeys::copy_pages(row_group.column(self.order_key)?)?,
                lowest_key,
            )?,
            is_early,
        });
        Ok(())
    }
}

/// The best orders all the workers have met.
struct BestOrders {
    capacity: usize,
    /// The revenue and key of each order kept; the least of them on top.
    kept: Mutex<BinaryHeap<Reverse<(u64, i64)>>>,
    /// What the least order kept brings in, once as many are kept as there
    /// is room for, and zero until then. An order that brings in less is
    /// not kept, so nobody needs to look at it.
    threshold: AtomicU64,
}

impl BestOrders {
    fn offer(&self, revenue: u64, key: i64) {
        if revenue < self.threshold.load(Ordering::Relaxed) {
            return;
        }
        let mut kept = self.kept.lock().expect("no holder of the lock panics");
        kept.push(Reverse((revenue, key)));
        if kept.len() > self.capacity {
            kept.pop();
        }
        if kept.len() == self.capacity
            && let Some(least) = kept.peek()
        {
            self.threshold.store(least.0.0, Ordering::Relaxed);
        }
    }

    /// The least sum of prices an order worth looking at has.
    fn find_price_limit(&self, whole_share: u64) -> u64 {
        self.threshold.load(Ordering::Relaxed).div_ceil(whole_share)
    }
}

/// What one row group holds of an order. A row group's first and last
/// orders may have more line items in a neighbouring row group.
struct OrderPart {
    key: i64,
    is_early: bool,
    revenue: u64,
    has_late_line: bool,
}

/// One row group's line items, as far as an order's revenue needs them.
struct OrderLines<'a> {
    rows: usize,
    /// Bit `row % 64` of word `row / 64` is set for the first line item of
    /// an order.
    starts: &'a [u64],
    lowest_key: i64,
    keys: KeyDirectory,
    prices: &'a [u32],
    ship_dates: IndexPicker,
    /// By ship date index: whether the date is after the day.
    is_late_date: Vec<bool>,
    discounts: IndexPicker,
    /// By discount index: what is left of a price after the discount, in
    /// the discount's smallest units.
    kept_shares: Vec<u64>,
    runs: &'a [OrderRun],
    /// The run the last order asked for lies in or before.
    run: usize,
}

impl OrderLines<'_> {
    /// The first row after `row` that starts an order, or the row count.
    #[inline(always)]
    fn find_next_start(&self, row: usize) -> usize {
        let mut word_index = (row + 1) / 64;
        let Some(word) = self.starts.get(word_index) else {
            return self.rows;
        };
        let mut later_starts = word >> ((row + 1) % 64) << ((row + 1) % 64);
        while later_starts == 0 {
            word_index += 1;
            match self.starts.get(word_index) {
                Some(word) => later_starts = *word,
                None => return self.rows,
            }
        }
        word_index * 64 + later_starts.trailing_zeros() as usize
    }

    /// What the row group holds of the order whose line items are rows
    /// `first_row..end_row`. Orders must be asked for in row order. The
    /// revenue is counted only for an order placed early enough.
    fn read_order(&mut self, first_row: usize, end_row: usize) -> Result<OrderPart, Error> {
        let key = self.lowest_key + i64::from(self.keys.read_at(first_row));
        while self
            .runs
            .get(self.run)
            .is_some_and(|run| run.highest_key < key)
        {
            self.run += 1;
        }
        let mut order = OrderPart {
            key,
            is_early: false,
            revenue: 0,
            has_late_line: false,
        };
        // A line item without an order is of no order placed early enough.
        let Some(run) = self.runs.get(self.run).filter(|run| run.lowest_key <= key) else {
            return Ok(order);
        };
        let (row, orders) = run.keys.find_rows((key - run.lowest_key) as u32);
        if orders > 1 {
            return Err(Error::Unsupported("two orders share a key".into()));
        }
        order.is_early = orders == 1 && run.is_early[row / 16] >> (row % 16) & 1 != 0;
        if !order.is_early {
            return Ok(order);
        }
        for row in first_row..end_row {
            let is_late = self
                .is_late_date
                .get(self.ship_dates.pick(row) as usize)
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            if !is_late {
                continue;
            }
            let kept_share = self
                .kept_shares
                .get(self.discounts.pick(row) as usize)
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            order.revenue += u64::from(self.prices[row]) * kept_share;
            order.has_late_line = true;
        }
        Ok(order)
    }
}

/// Finds the orders that bring in the most.
struct LineItemConsumer {
    order_key: usize,
    price: usize,
    ship_date: usize,
    discount: usize,
    /// The day the line items are shipped after, in days since 1970-01-01.
    ship_after: i32,
    /// One, in the discount's smallest units.
    whole_share: u64,
    /// The orders' row groups, in key order.
    runs: Arc<Vec<OrderRun>>,
    best: Arc<BestOrders>,
    /// The lowest and highest order key of every row group read.
    key_bounds: Vec<(i64, i64)>,
    end_parts: Vec<OrderPart>,
    prices: Vec<u32>,
    starts: Vec<u64>,
    heavy_marks: Vec<u32>,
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
        self.key_bounds.push((lowest_key, highest_key));
        // An order's prices bound its revenue only if no price is negative
        // and no discount takes more than the price or adds to it.
        let (lowest_price, highest_price) = row_group.read_integer_bounds(self.price)?;
        if lowest_price < 0 || highest_price > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a price is negative or does not fit 32 bits".into(),
            ));
        }
        let discount_chunk = row_group.column(self.discount)?;
        let kept_shares: Vec<u64> = discount_chunk
            .read_i64_dictionary()?
            .iter()
            .map(|discount| {
                u64::try_from(*discount)
                    .ok()
                    .and_then(|discount| self.whole_share.checked_sub(discount))
                    .ok_or_else(|| Error::Unsupported("a discount is not between 0 and 1".into()))
            })
            .collect::<Result<_, _>>()?;
        let ship_chunk = row_group.column(self.ship_date)?;
        let is_late_date: Vec<bool> = ship_chunk
            .read_i32_dictionary()?
            .iter()
            .map(|date| *date > self.ship_after)
            .collect();

        // The prices, with zeros after them for every row to have
        // `HEAVY_SPAN` places from it on.
        let blocks = rows.div_ceil(HEAVY_BLOCK);
        self.prices.resize(blocks * HEAVY_BLOCK + HEAVY_SPAN, 0);
        DeltaReader::new(row_group.column(self.price)?)?.read_u32(&mut self.prices[..rows]);
        self.prices[rows..].fill(0);
        self.starts.clear();
        self.starts.resize(blocks, 0);
        let key_chunk = row_group.column(self.order_key)?;
        let keys = KeyDirectory::new_marking_starts(key_chunk, lowest_key, &mut self.starts)?;

        // With a start in every `HEAVY_SPAN - 1` rows, no order has more
        // line items than that, and its prices add up to no more than those
        // of the `HEAVY_SPAN` rows from the even row it starts at or after.
        let mut lacks_start = 0;
        let mut starts_before = 0u64;
        for (block, starts) in self.starts.iter().enumerate() {
            let pair = u128::from(starts_before) | u128::from(*starts) << 64;
            let mut within = pair;
            for back in 1..HEAVY_SPAN - 1 {
                within |= pair << back;
            }
            let rows_of_block = (rows - block * HEAVY_BLOCK).min(HEAVY_BLOCK);
            lacks_start |= !((within >> 64) as u64) & (u64::MAX >> (64 - rows_of_block));
            starts_before = *starts;
        }
        let mut price_limit = self.best.find_price_limit(self.whole_share);
        // The pairs of rows that may hold the start of an order whose
        // prices add up to the limit.
        self.heavy_marks.clear();
        self.heavy_marks.resize(blocks, u32::MAX);
        if lacks_start == 0 && highest_price * HEAVY_SPAN as i64 <= i64::from(u32::MAX) {
            let limit = u32::try_from(price_limit).unwrap_or(u32::MAX);
            mark_heavy_pairs(&self.prices, limit, &mut self.heavy_marks);
        }
        let mut lines = OrderLines {
            rows,
            starts: &self.starts,
            lowest_key,
            keys,
            prices: &self.prices,
            ship_dates: IndexPicker::new(ship_chunk)?,
            is_late_date,
            discounts: IndexPicker::new(discount_chunk)?,
            kept_shares,
            runs: &self.runs,
            run: self
                .runs
                .partition_point(|run| run.highest_key < lowest_key),
        };

        // The row group's first order is read whatever its prices add up
        // to, as its last one is: either may go on in another row group.
        let first_end = lines.find_next_start(0);
        let first_order = lines.read_order(0, first_end)?;
        if first_order.is_early {
            self.end_parts.push(first_order);
        }
        if first_end == rows {
            return Ok(());
        }
        let last_row = rows - 1;
        let mut last_block = last_row / HEAVY_BLOCK;
        let rows_after = 63 - last_row % HEAVY_BLOCK;
        let mut last_starts = self.starts[last_block] << rows_after >> rows_after;
        while last_starts == 0 {
            last_block -= 1;
            last_starts = self.starts[last_block];
        }
        let last_start = last_block * HEAVY_BLOCK + 63 - last_starts.leading_zeros() as usize;
        for (block, mark) in self.heavy_marks.iter().enumerate() {
            if *mark == 0 {
                continue;
            }
            // Each pair's bit, moved to the place of the first of its two
            // rows and then copied to the second.
            let mut heavy_rows = u64::from(*mark);
            heavy_rows = (heavy_rows | heavy_rows << 16) & 0x0000_FFFF_0000_FFFF;
            heavy_rows = (heavy_rows | heavy_rows << 8) & 0x00FF_00FF_00FF_00FF;
            heavy_rows = (heavy_rows | heavy_rows << 4) & 0x0F0F_0F0F_0F0F_0F0F;
            heavy_rows = (heavy_rows | heavy_rows << 2) & 0x3333_3333_3333_3333;
            heavy_rows = (heavy_rows | heavy_rows << 1) & 0x5555_5555_5555_5555;
            let mut starts = self.starts[block] & (heavy_rows | heavy_rows << 1);
            while starts != 0 {
                let first_row = block * HEAVY_BLOCK + starts.trailing_zeros() as usize;
                starts &= starts - 1;
                if first_row == 0 || first_row == last_start {
                    continue;
                }
                let end_row = lines.find_next_start(first_row);
                let prices = &self.prices[first_row..end_row];
                let price_sum: u64 = prices.iter().map(|price| u64::from(*price)).sum();
                if price_sum < price_limit {
                    continue;
                }
                let order = lines.read_order(first_row, end_row)?;
                if order.is_early && order.has_late_line {
                    self.best.offer(order.revenue, order.key);
                    price_limit = self.best.find_price_limit(self.whole_share);
                }
            }
        }
        let last_order = lines.read_order(last_start, rows)?;
        if last_order.is_early {
            self.end_parts.push(last_order);
        }
        Ok(())
    }
}

/// One of the best orders, read from the orders.
struct FoundOrder {
    key: i64,
    customer_key: i64,
    date: i32,
    ship_priority: i32,
}

/// Reads the customer, date and priority of the orders whose keys it was
/// given.
struct OrderConsumer {
    order_key: usize,
    customer_key: usize,
    date: usize,
    ship_priority: usize,
    /// The keys of the orders to read, ascending.
    wanted: Arc<Vec<i64>>,
    found: Vec<FoundOrder>,
}

impl RowGroupConsumer for OrderConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.order_key)?;
        let from = self.wanted.partition_point(|key| *key < lowest_key);
        let to = self.wanted.partition_point(|key| *key <= highest_key);
        if from == to {
            return Ok(());
        }
        let mut keys = AscendingKeys::new(row_group.column(self.order_key)?, lowest_key)?;
        let mut found_keys = Vec::with_capacity(to - from);
        let mut rows = Vec::with_capacity(to - from);
        for key in &self.wanted[from..to] {
            let (row, orders) = keys.seek((key - lowest_key) as u32)?;
            if orders > 1 {
                return Err(Error::Unsupported("two orders share a key".into()));
            }
            if orders == 1 {
                found_keys.push(*key);
                rows.push(row);
            }
        }
        let mut customer_keys = Vec::with_capacity(rows.len());
        DeltaReader::new(row_group.column(self.customer_key)?)?
            .read_rows(&rows, &mut customer_keys);
        let date_chunk = row_group.column(self.date)?;
        let dates = date_chunk.read_i32_dictionary()?;
        let mut date_indices = IndexPicker::new(date_chunk)?;
        let priority_chunk = row_group.column(self.ship_priority)?;
        let priorities = priority_chunk.read_i32_dictionary()?;
        let mut priority_indices = IndexPicker::new(priority_chunk)?;
        let past_dictionary = || Error::Unsupported("an index points past its dictionary".into());
        for ((key, row), customer_key) in found_keys.into_iter().zip(rows).zip(customer_keys) {
            self.found.push(FoundOrder {
                key,
                customer_key,
                date: *dates
                    .get(date_indices.pick(row) as usize)
                    .ok_or_else(past_dictionary)?,
                ship_priority: *priorities
                    .get(priority_indices.pick(row) as usize)
                    .ok_or_else(past_dictionary)?,
            });
        }
        Ok(())
    }
}

/// Finds which of the customers whose keys it was given are of the segment.
struct CustomerConsumer {
    key: usize,
    segment: usize,
    wanted_segment: Arc<[u8]>,
    /// The keys of the customers to look up, ascending.
    wanted: Arc<Vec<i64>>,
    in_segment: Vec<i64>,
}

impl RowGroupConsumer for CustomerConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.key)?;
        let from = self.wanted.partition_point(|key| *key < lowest_key);
        let to = self.wanted.partition_point(|key| *key <= highest_key);
        if from == to {
            return Ok(());
        }
        if !(0..1 << 31).contains(&highest_key.wrapping_sub(lowest_key)) {
            return Err(Error::Unsupported(
                "a row group's customer keys span more than 31 bits".into(),
            ));
        }
        let mut keys = AscendingKeys::new(row_group.column(self.key)?, lowest_key)?;
        let segment_chunk = row_group.column(self.segment)?;
        let segments = segment_chunk.read_byte_array_dictionary()?;
        let mut segment_indices = IndexPicker::new(segment_chunk)?;
        for key in &self.wanted[from..to] {
            let (row, customers) = keys.seek((key - lowest_key) as u32)?;
            if customers > 1 {
                return Err(Error::Unsupported("two customers share a key".into()));
            }
            if customers == 0 {
                continue;
            }
            let segment = segments
                .get(segment_indices.pick(row) as usize)
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            if **segment == *self.wanted_segment {
                self.in_segment.push(*key);
            }
        }
        Ok(())
    }
}

/// The statement's constants: the one a discount is taken from, the market
/// segment, the day the orders are placed before, the day the line items
/// are shipped after, and how many orders are wanted.
pub fn run(context: &QueryContext<'_>, literals: &Literals) -> Result<RecordBatch, Error> {
    literals.expect(0, "1")?;
    let wanted_segment: Arc<[u8]> = Arc::from(literals.read_text(1).as_bytes());
    let end_date = literals.read_date(2)?;
    let ship_after = literals.read_date(3)?;
    let orders_wanted = usize::try_from(literals.read_integer(4)?)
        .map_err(|_| Error::Unsupported("a negative number of orders is asked for".into()))?;

    // The line items' row groups are listed while the orders are read.
    let (line_items, orders_read) = std::thread::scope(|scope| {
        let line_items = scope.spawn(|| context.load_table("lineitem"));
        let read_orders = || {
            let orders = context.load_table("orders")?;
            let order_key = context.find_column(&orders, "o_orderkey")?;
            let date = context.find_column(&orders, "o_orderdate")?;
            let consumers =
                scan_row_groups(context.dispatcher, &orders, &[order_key, date], || {
                    OrderDateConsumer {
                        order_key,
                        date,
                        end_date,
                        runs: Vec::new(),
                    }
                })?;
            let mut runs: Vec<OrderRun> = consumers
                .into_iter()
                .flat_map(|consumer| consumer.runs)
                .collect();
            runs.sort_unstable_by_key(|run| run.lowest_key);
            if !runs
                .windows(2)
                .all(|pair| pair[0].highest_key < pair[1].lowest_key)
            {
                return Err(Error::Unsupported(
                    "two row groups of orders overlap in their keys".into(),
                ));
            }
            Ok((orders, order_key, date, runs))
        };
        let orders_read = read_orders();
        let line_items = line_items
            .join()
            .expect("listing row groups does not panic");
        (line_items, orders_read)
    });
    let (orders, order_key, order_date, runs) = orders_read?;
    let runs = Arc::new(runs);
    let line_items = line_items?;

    let line_order_key = context.find_column(&line_items, "l_orderkey")?;
    let price = context.find_column(&line_items, "l_extendedprice")?;
    let ship_date = context.find_column(&line_items, "l_shipdate")?;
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
    let whole_share = 10u64.pow(discount_scale);
    let best_orders = Arc::new(BestOrders {
        capacity: (orders_wanted * KEPT_PER_ORDER_ASKED).max(1),
        kept: Mutex::new(BinaryHeap::new()),
        threshold: AtomicU64::new(0),
    });
    let consumers = scan_row_groups(
        context.dispatcher,
        &line_items,
        &[line_order_key, price, ship_date, discount],
        || LineItemConsumer {
            order_key: line_order_key,
            price,
            ship_date,
            discount,
            ship_after,
            whole_share,
            runs: Arc::clone(&runs),
            best: Arc::clone(&best_orders),
            key_bounds: Vec::new(),
            end_parts: Vec::new(),
            prices: Vec::new(),
            starts: Vec::new(),
            heavy_marks: Vec::new(),
        },
    )?;

    // Every order placed early enough that brings in more than this is
    // among the kept: no worker left out one that does.
    let kept_above = best_orders.threshold.load(Ordering::Relaxed);
    let mut best: Vec<(u64, i64)> = best_orders
        .kept
        .lock()
        .expect("no holder of the lock panics")
        .iter()
        .map(|kept| kept.0)
        .collect();
    let mut end_parts = Vec::new();
    let mut key_bounds = Vec::new();
    for consumer in consumers {
        end_parts.extend(consumer.end_parts);
        key_bounds.extend(consumer.key_bounds);
    }
    // Row groups whose order keys overlap would not hold each order's line
    // items in a row; an order may end one row group and start the next.
    // Whether any do is found out while the best orders are looked up.
    let finds_overlap = std::thread::spawn(move || {
        key_bounds.sort_unstable();
        key_bounds.windows(2).any(|pair| pair[0].1 > pair[1].0)
    });
    // An order at the end of one row group and the start of the next is one
    // order.
    end_parts.sort_unstable_by_key(|part| part.key);
    for parts in end_parts.chunk_by(|one, other| one.key == other.key) {
        if parts.iter().any(|part| part.has_late_line) {
            best.push((parts.iter().map(|part| part.revenue).sum(), parts[0].key));
        }
    }
    best.sort_unstable_by_key(|order| Reverse(*order));

    let customers = context.load_table("customer")?;
    let customer_key = context.find_column(&customers, "c_custkey")?;
    let segment = context.find_column(&customers, "c_mktsegment")?;
    let order_customer = context.find_column(&orders, "o_custkey")?;
    let ship_priority = context.find_column(&orders, "o_shippriority")?;
    let mut customer_row_groups = Vec::with_capacity(customers.row_groups().len());
    for (index, row_group) in customers.row_groups().iter().enumerate() {
        let (lowest, highest) = RowGroupPages::read_bounds_of(row_group, customer_key)?;
        customer_row_groups.push((lowest, highest, index));
    }
    customer_row_groups.sort_unstable();

    // The best orders have their customers looked up, best first, until
    // enough orders of the segment are found that no later one can displace.
    let mut of_segment: Vec<(u64, FoundOrder)> = Vec::new();
    let mut looked_up = 0;
    while looked_up < best.len() {
        if of_segment.len() >= orders_wanted {
            let mut revenues: Vec<u64> = of_segment.iter().map(|(revenue, _)| *revenue).collect();
            revenues.sort_unstable_by_key(|revenue| Reverse(*revenue));
            if orders_wanted == 0 || best[looked_up].0 < revenues[orders_wanted - 1] {
                break;
            }
        }
        let looked_up_at_once = (orders_wanted * LOOKED_UP_PER_ORDER_ASKED).max(1);
        let batch = &best[looked_up..(looked_up + looked_up_at_once).min(best.len())];
        looked_up += batch.len();

        let mut wanted_orders: Vec<i64> = batch.iter().map(|(_, key)| *key).collect();
        wanted_orders.sort_unstable();
        let mut order_row_groups: Vec<usize> = wanted_orders
            .iter()
            .filter_map(|key| {
                let run = &runs.get(runs.partition_point(|run| run.highest_key < *key))?;
                (run.lowest_key <= *key).then_some(run.row_group_index)
            })
            .collect();
        order_row_groups.sort_unstable();
        order_row_groups.dedup();
        let wanted_orders = Arc::new(wanted_orders);
        let mut found: Vec<FoundOrder> = scan_some_row_groups(
            context.dispatcher,
            &orders,
            Some(order_row_groups),
            &[order_key, order_customer, order_date, ship_priority],
            || OrderConsumer {
                order_key,
                customer_key: order_customer,
                date: order_date,
                ship_priority,
                wanted: Arc::clone(&wanted_orders),
                found: Vec::new(),
            },
        )?
        .into_iter()
        .flat_map(|consumer| consumer.found)
        .collect();

        let mut wanted_customers: Vec<i64> = found.iter().map(|order| order.customer_key).collect();
        wanted_customers.sort_unstable();
        wanted_customers.dedup();
        let mut customer_groups: Vec<usize> = wanted_customers
            .iter()
            .filter_map(|key| {
                let place = customer_row_groups.partition_point(|(_, highest, _)| highest < key);
                let (lowest, _, index) = customer_row_groups.get(place)?;
                (lowest <= key).then_some(*index)
            })
            .collect();
        customer_groups.sort_unstable();
        customer_groups.dedup();
        let wanted_customers = Arc::new(wanted_customers);
        let mut in_segment: Vec<i64> = scan_some_row_groups(
            context.dispatcher,
            &customers,
            Some(customer_groups),
            &[customer_key, segment],
            || CustomerConsumer {
                key: customer_key,
                segment,
                wanted_segment: Arc::clone(&wanted_segment),
                wanted: Arc::clone(&wanted_customers),
                in_segment: Vec::new(),
            },
        )?
        .into_iter()
        .flat_map(|consumer| consumer.in_segment)
        .collect();
        in_segment.sort_unstable();

        found.retain(|order| in_segment.binary_search(&order.customer_key).is_ok());
        for order in found {
            let revenue = batch
                .iter()
                .find(|(_, key)| *key == order.key)
                .expect("an order found was asked for")
                .0;
            of_segment.push((revenue, order));
        }
    }
    of_segment.sort_unstable_by_key(|(revenue, order)| (Reverse(*revenue), order.date, order.key));
    of_segment.truncate(orders_wanted);
    // Orders that bring in no more than what the workers stopped keeping
    // may be missing, so the last one returned has to bring in more.
    let is_complete = kept_above == 0
        || (of_segment.len() == orders_wanted
            && of_segment
                .last()
                .is_none_or(|(revenue, _)| *revenue > kept_above));
    if !is_complete {
        return Err(Error::Unsupported(
            "too few of the orders kept are of the segment".into(),
        ));
    }
    if finds_overlap.join().expect("sorting does not panic") {
        return Err(Error::Unsupported(
            "two row groups of line items overlap in their order keys".into(),
        ));
    }

    // The runs are many allocations, given back by several threads at once.
    if let Ok(mut runs) = Arc::try_unwrap(runs) {
        let runs_per_thread = runs.len().div_ceil(RUN_DROPPING_THREADS).max(1);
        std::thread::scope(|scope| {
            while !runs.is_empty() {
                let some_runs = runs.split_off(runs.len().saturating_sub(runs_per_thread));
                scope.spawn(move || drop(some_runs));
            }
        });
    }

    ResultValues::build_batch(
        context.result_columns,
        vec![
            ResultValues::Int64(of_segment.iter().map(|(_, order)| order.key).collect()),
            ResultValues::Decimal(
                of_segment
                    .iter()
                    .map(|(revenue, _)| i128::from(*revenue))
                    .collect(),
            ),
            ResultValues::Date(of_segment.iter().map(|(_, order)| order.date).collect()),
            ResultValues::Int64(
                of_segment
                    .iter()
                    .map(|(_, order)| i64::from(order.ship_priority))
                    .collect(),
            ),
        ],
    )
}
