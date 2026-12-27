//! The orders whose line items add up to more than a given quantity: the
//! top few by price, each with its customer.
//!
//! Line items are stored in order of their order key, so an order's quantity
//! is the sum over a run of equal keys. One pass over the line items finds
//! the orders past the limit, a pass over the orders reads those orders'
//! columns, and the customers of the top orders are read from just the row
//! groups that hold them.

use std::cmp::Reverse;
use std::sync::Arc;

use ahash::HashMap;
use arrow_array::RecordBatch;

use super::columns::{ByteArrayChunk, DeltaReader, IndexReader};
use super::result::ResultValues;
use super::scan::{RowGroupConsumer, RowGroupPages, scan_row_groups, scan_some_row_groups};
use super::{Error, Literals, QueryContext};

pub const STATEMENT: &str = include_str!("statements/large_orders.sql");

/// A multiple of the longest run of bit-packed indices a page holds under
/// one header (63 groups of 8), so a column of full runs is unpacked in whole
/// runs.
const BATCH_ROWS: usize = 4 * 504;

/// What a row group holds of its first and of its last order. Either may
/// have more line items in a neighbouring row group.
struct RowGroupEnds {
    first_key: i64,
    first_quantity: i64,
    last_key: i64,
    last_quantity: i64,
    /// Whether every line item of the row group is of one order, which the
    /// first key and quantity then describe.
    is_one_order: bool,
}

/// Sums the quantity of each order's line items.
struct QuantityConsumer {
    order_key: usize,
    quantity: usize,
    limit: i64,
    ends: Vec<RowGroupEnds>,
    /// The key and quantity of each order past the limit whose line items
    /// all lie inside one row group.
    large_orders: Vec<(i64, i64)>,
}

impl RowGroupConsumer for QuantityConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        if row_group.row_count() == 0 {
            return Ok(());
        }
        let key_chunk = row_group.column(self.order_key)?;
        let quantity_chunk = row_group.column(self.quantity)?;
        let quantities = quantity_chunk.read_i64_dictionary()?;
        if quantities.len() > 256 || quantities.iter().any(|&quantity| quantity < 0) {
            return Err(Error::Unsupported(
                "more than 256 quantities, or a negative one".into(),
            ));
        }
        let mut quantity_of_index = [0i64; 256];
        quantity_of_index[..quantities.len()].copy_from_slice(&quantities);
        // Keys are compared by their low 32 bits and widened again from the
        // row group's lowest key, which takes a row group whose keys span
        // less than 31 bits.
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.order_key)?;
        if !(0..1 << 31).contains(&highest_key.wrapping_sub(lowest_key)) {
            return Err(Error::Unsupported(
                "a row group's order keys span more than 31 bits".into(),
            ));
        }
        let widen_key = |key: u32| lowest_key + i64::from(key.wrapping_sub(lowest_key as u32));

        let mut key_reader = DeltaReader::new(key_chunk)?;
        let mut quantity_reader = IndexReader::new(quantity_chunk, 8)?;
        let mut keys = [0u32; BATCH_ROWS];
        let mut indices = [0u8; BATCH_ROWS];
        let first_large_order = self.large_orders.len();
        let mut first_key = None;
        let mut first_quantity = 0;
        let mut is_in_first_order = true;
        let mut previous_key = 0;
        let mut quantity_so_far = 0;
        let mut descents = 0;
        let mut rows_left = row_group.row_count();
        while rows_left > 0 {
            let rows = rows_left.min(BATCH_ROWS);
            rows_left -= rows;
            let keys = &mut keys[..rows];
            let indices = &mut indices[..rows];
            key_reader.read_u32(keys);
            quantity_reader.read(indices);
            let largest_index = indices.iter().fold(0u8, |a, &b| a.max(b));
            if usize::from(largest_index) >= quantities.len() {
                return Err(Error::Unsupported(
                    "an index points past its dictionary".into(),
                ));
            }
            let first_key = *first_key.get_or_insert_with(|| {
                previous_key = keys[0];
                keys[0]
            });

            // A key below the one before it shows as a difference with its
            // top bit set.
            let mut key_before = previous_key;
            for key in keys.iter() {
                descents |= key.wrapping_sub(key_before) >> 31;
                key_before = *key;
            }
            if is_in_first_order {
                let run = keys.iter().take_while(|key| **key == first_key).count();
                first_quantity += indices[..run]
                    .iter()
                    .map(|index| quantity_of_index[usize::from(*index)])
                    .sum::<i64>();
                is_in_first_order = run == rows;
            }
            for (key, index) in keys.iter().zip(indices.iter()) {
                let quantity = quantity_of_index[usize::from(*index)];
                quantity_so_far = if *key == previous_key {
                    quantity_so_far + quantity
                } else {
                    quantity
                };
                previous_key = *key;
                // Seldom true. An order past the limit is pushed once for
                // each of its line items from there on, the last with its
                // whole quantity.
                if quantity_so_far > self.limit {
                    self.large_orders.push((widen_key(*key), quantity_so_far));
                }
            }
        }
        if descents != 0 {
            return Err(Error::Unsupported(
                "the line items are not stored in order of their order key".into(),
            ));
        }

        let first_key = widen_key(first_key.expect("the row group has rows"));
        let last_key = widen_key(previous_key);
        // The first and last orders are settled once the row groups are put
        // in order. Of the others, keep the last push of each.
        let mut kept = first_large_order;
        for pushed in first_large_order..self.large_orders.len() {
            let (key, quantity) = self.large_orders[pushed];
            if key == first_key || key == last_key {
                continue;
            }
            if kept > first_large_order && self.large_orders[kept - 1].0 == key {
                self.large_orders[kept - 1].1 = quantity;
            } else {
                self.large_orders[kept] = (key, quantity);
                kept += 1;
            }
        }
        self.large_orders.truncate(kept);
        self.ends.push(RowGroupEnds {
            first_key,
            first_quantity,
            last_key,
            last_quantity: quantity_so_far,
            is_one_order: is_in_first_order,
        });
        Ok(())
    }
}

struct Order {
    key: i64,
    /// Where the order is stored: its row group in the table, and its row
    /// in the row group.
    row_group: usize,
    row: usize,
    /// Days since 1970-01-01.
    date: i32,
    price: i64,
    quantity: i64,
}

/// Reads the date and price of the orders whose keys it was given.
struct OrderConsumer {
    order_key: usize,
    date: usize,
    price: usize,
    /// The key and quantity of every order to read, in key order.
    large_orders: Arc<Vec<(i64, i64)>>,
    orders: Vec<Order>,
}

impl RowGroupConsumer for OrderConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.order_key)?;
        let from = self
            .large_orders
            .partition_point(|(key, _)| *key < lowest_key);
        let to = self
            .large_orders
            .partition_point(|(key, _)| *key <= highest_key);
        let wanted = &self.large_orders[from..to];
        if wanted.is_empty() {
            return Ok(());
        }
        // Keys are searched as their distance from the row group's lowest
        // key, kept in 32 bits.
        if !(0..1 << 31).contains(&highest_key.wrapping_sub(lowest_key)) {
            return Err(Error::Unsupported(
                "a row group's order keys span more than 31 bits".into(),
            ));
        }
        let measure_key = |key: u32| key.wrapping_sub(lowest_key as u32);

        let mut key_reader = DeltaReader::new(row_group.column(self.order_key)?)?;
        let mut keys = [0u32; BATCH_ROWS];
        let mut found_rows = Vec::with_capacity(wanted.len());
        let mut found_orders = Vec::with_capacity(wanted.len());
        let mut searched = 0;
        let mut key_before = None;
        let mut disorder = 0;
        let mut batch_start = 0;
        while batch_start < row_group.row_count() && searched < wanted.len() {
            let rows = (row_group.row_count() - batch_start).min(BATCH_ROWS);
            let keys = &mut keys[..rows];
            key_reader.read_u32(keys);
            // Each key must be above the one before it: a difference of zero
            // or with its top bit set is not.
            let mut before = key_before.unwrap_or(keys[0].wrapping_sub(1));
            for key in keys.iter() {
                disorder |= key.wrapping_sub(before).wrapping_sub(1) >> 31;
                before = *key;
            }
            key_before = Some(before);
            let last_in_batch = lowest_key + i64::from(measure_key(before));
            while searched < wanted.len() && wanted[searched].0 <= last_in_batch {
                let distance = (wanted[searched].0 - lowest_key) as u32;
                if let Ok(row) = keys.binary_search_by_key(&distance, |key| measure_key(*key)) {
                    found_rows.push(batch_start + row);
                    found_orders.push(wanted[searched]);
                }
                searched += 1;
            }
            batch_start += rows;
        }
        if disorder != 0 {
            return Err(Error::Unsupported(
                "a row group's orders are not in order of their key, or two share one".into(),
            ));
        }
        if found_rows.is_empty() {
            return Ok(());
        }

        let (lowest_price, highest_price) = row_group.read_integer_bounds(self.price)?;
        let mut price_reader = DeltaReader::new(row_group.column(self.price)?)?;
        let mut prices = Vec::with_capacity(found_rows.len());
        if lowest_price >= 0 && highest_price <= i64::from(u32::MAX) {
            let mut narrow_prices = Vec::with_capacity(found_rows.len());
            price_reader.read_u32_rows(&found_rows, &mut narrow_prices);
            prices.extend(narrow_prices.into_iter().map(i64::from));
        } else {
            price_reader.read_rows(&found_rows, &mut prices);
        }
        let date_chunk = row_group.column(self.date)?;
        let dates = date_chunk.read_i32_dictionary()?;
        let mut date_indices: Vec<u16> = Vec::with_capacity(found_rows.len());
        IndexReader::new(date_chunk, 16)?.read_rows(&found_rows, &mut date_indices);
        for (found, (key, quantity)) in found_orders.into_iter().enumerate() {
            let date = *dates
                .get(usize::from(date_indices[found]))
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            self.orders.push(Order {
                key,
                row_group: row_group.row_group_index(),
                row: found_rows[found],
                date,
                price: prices[found],
                quantity,
            });
        }
        Ok(())
    }
}

/// Reads the customer keys of the orders at the rows it was given.
struct OrderCustomerConsumer {
    customer_key: usize,
    /// By row group: the rows to read, in order.
    rows: Arc<HashMap<usize, Vec<usize>>>,
    /// The row group, row and customer key of each order read.
    customer_keys: Vec<(usize, usize, i64)>,
}

impl RowGroupConsumer for OrderCustomerConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let index = row_group.row_group_index();
        let rows = &self.rows[&index];
        let mut customer_keys = Vec::with_capacity(rows.len());
        DeltaReader::new(row_group.column(self.customer_key)?)?.read_rows(rows, &mut customer_keys);
        self.customer_keys.extend(
            rows.iter()
                .zip(customer_keys)
                .map(|(row, customer_key)| (index, *row, customer_key)),
        );
        Ok(())
    }
}

/// Reads the names of the customers whose keys it was given.
struct CustomerConsumer {
    customer_key: usize,
    name: usize,
    /// The keys of the customers to read, in order.
    wanted: Arc<Vec<i64>>,
    names: Vec<(i64, String)>,
    keys: Vec<i64>,
}

impl RowGroupConsumer for CustomerConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        self.keys.resize(row_group.row_count(), 0);
        DeltaReader::new(row_group.column(self.customer_key)?)?.read(&mut self.keys);
        if !self.keys.windows(2).all(|pair| pair[0] < pair[1]) {
            return Err(Error::Unsupported(
                "a row group's customers are not in order of their key, or two share one".into(),
            ));
        }
        let names = ByteArrayChunk::read(row_group.column(self.name)?)?;
        for key in self.wanted.iter() {
            if let Ok(row) = self.keys.binary_search(key) {
                let name = String::from_utf8_lossy(names.read_value(row)).into_owned();
                self.names.push((*key, name));
            }
        }
        Ok(())
    }
}

/// The statement's constants: the quantity an order's line items must add up
/// to more than, and how many orders to return.
pub fn run(context: &QueryContext<'_>, literals: &Literals) -> Result<RecordBatch, Error> {
    let line_items = context.load_table("lineitem")?;
    let order_key = context.find_column(&line_items, "l_orderkey")?;
    let quantity = context.find_column(&line_items, "l_quantity")?;
    let limit = literals.read_decimal(0, context.find_scale(&line_items, quantity)?)?;
    let row_limit = usize::try_from(literals.read_integer(1)?)
        .map_err(|_| Error::Unsupported("the row limit is too large".into()))?;

    let consumers = scan_row_groups(
        context.dispatcher,
        &line_items,
        &[order_key, quantity],
        || QuantityConsumer {
            order_key,
            quantity,
            limit,
            ends: Vec::new(),
            large_orders: Vec::new(),
        },
    )?;
    let mut large_orders = Vec::new();
    let mut ends = Vec::new();
    for consumer in consumers {
        large_orders.extend(consumer.large_orders);
        ends.extend(consumer.ends);
    }
    // The table may list its files in any order. Put in order of their
    // keys, an order at the end of a row group goes on at the start of the
    // next one, as long as the keys match; row groups whose keys overlap
    // would not hold each order's line items together.
    ends.sort_unstable_by_key(|ends| (ends.first_key, ends.last_key));
    let mut open: Option<(i64, i64)> = None;
    let mut close = |order: Option<(i64, i64)>| {
        if let Some((key, quantity)) = order.filter(|(_, quantity)| *quantity > limit) {
            large_orders.push((key, quantity));
        }
    };
    for ends in &ends {
        open = match open {
            Some((key, _)) if key > ends.first_key => {
                return Err(Error::Unsupported(
                    "two row groups of line items overlap in their order keys".into(),
                ));
            }
            Some((key, quantity)) if key == ends.first_key => {
                Some((key, quantity + ends.first_quantity))
            }
            earlier => {
                close(earlier);
                Some((ends.first_key, ends.first_quantity))
            }
        };
        if !ends.is_one_order {
            close(open);
            open = Some((ends.last_key, ends.last_quantity));
        }
    }
    close(open);
    large_orders.sort_unstable();
    let large_orders = Arc::new(large_orders);

    let orders = context.load_table("orders")?;
    let order_key = context.find_column(&orders, "o_orderkey")?;
    let date = context.find_column(&orders, "o_orderdate")?;
    let price = context.find_column(&orders, "o_totalprice")?;
    let consumers = scan_row_groups(
        context.dispatcher,
        &orders,
        &[order_key, date, price],
        || OrderConsumer {
            order_key,
            date,
            price,
            large_orders: Arc::clone(&large_orders),
            orders: Vec::new(),
        },
    )?;
    let mut top_orders: Vec<Order> = consumers
        .into_iter()
        .flat_map(|consumer| consumer.orders)
        .collect();
    top_orders.sort_unstable_by_key(|order| (Reverse(order.price), order.date, order.key));
    top_orders.truncate(row_limit);

    // Only the orders returned need their customers.
    let customer_key = context.find_column(&orders, "o_custkey")?;
    let mut rows_by_row_group: HashMap<usize, Vec<usize>> = HashMap::default();
    for order in &top_orders {
        rows_by_row_group
            .entry(order.row_group)
            .or_default()
            .push(order.row);
    }
    for rows in rows_by_row_group.values_mut() {
        rows.sort_unstable();
    }
    let mut selected: Vec<usize> = rows_by_row_group.keys().copied().collect();
    selected.sort_unstable();
    let rows_by_row_group = Arc::new(rows_by_row_group);
    let consumers = scan_some_row_groups(
        context.dispatcher,
        &orders,
        Some(selected),
        &[customer_key],
        || OrderCustomerConsumer {
            customer_key,
            rows: Arc::clone(&rows_by_row_group),
            customer_keys: Vec::new(),
        },
    )?;
    let customer_of_order: HashMap<(usize, usize), i64> = consumers
        .into_iter()
        .flat_map(|consumer| consumer.customer_keys)
        .map(|(row_group, row, customer_key)| ((row_group, row), customer_key))
        .collect();
    let customer_keys: Vec<i64> = top_orders
        .iter()
        .map(|order| customer_of_order[&(order.row_group, order.row)])
        .collect();

    let customers = context.load_table("customer")?;
    let customer_key = context.find_column(&customers, "c_custkey")?;
    let name = context.find_column(&customers, "c_name")?;
    let mut wanted = customer_keys.clone();
    wanted.sort_unstable();
    wanted.dedup();
    let mut selected = Vec::new();
    for (index, row_group) in customers.row_groups().iter().enumerate() {
        let (lowest_key, highest_key) = RowGroupPages::read_bounds_of(row_group, customer_key)?;
        let from = wanted.partition_point(|key| *key < lowest_key);
        if wanted.get(from).is_some_and(|key| *key <= highest_key) {
            selected.push(index);
        }
    }
    let wanted = Arc::new(wanted);
    let consumers = scan_some_row_groups(
        context.dispatcher,
        &customers,
        Some(selected),
        &[customer_key, name],
        || CustomerConsumer {
            customer_key,
            name,
            wanted: Arc::clone(&wanted),
            names: Vec::new(),
            keys: Vec::new(),
        },
    )?;
    let names: HashMap<i64, String> = consumers
        .into_iter()
        .flat_map(|consumer| consumer.names)
        .collect();
    // An order without a customer is not in the statement's result, and the
    // order after the last one taken would be.
    let customer_names = customer_keys
        .iter()
        .map(|customer_key| {
            names.get(customer_key).cloned().ok_or_else(|| {
                Error::Unsupported("an order's customer is not among the customers".into())
            })
        })
        .collect::<Result<Vec<String>, Error>>()?;

    ResultValues::build_batch(
        context.result_columns,
        vec![
            ResultValues::Text(customer_names),
            ResultValues::Int64(customer_keys),
            ResultValues::Int64(top_orders.iter().map(|order| order.key).collect()),
            ResultValues::Date(top_orders.iter().map(|order| order.date).collect()),
            ResultValues::Decimal(
                top_orders
                    .iter()
                    .map(|order| i128::from(order.price))
                    .collect(),
            ),
            ResultValues::Decimal(
                top_orders
                    .iter()
                    .map(|order| i128::from(order.quantity))
                    .collect(),
            ),
        ],
    )
}
