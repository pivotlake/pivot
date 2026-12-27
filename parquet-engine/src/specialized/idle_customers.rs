//! The customers of some country codes who never ordered and whose balance
//! is above the average positive balance of those country codes: their
//! number and total balance per country code. A customer's country code is
//! the first two characters of its phone number.
//!
//! Every customer the statement counts is also one the average is taken
//! over, so the customers are read once. Whether a customer ever ordered is
//! one bit, set while the orders' customer keys go by.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::RecordBatch;

use super::bits::prefetch_at;
use super::columns::{ByteArrayChunk, DeltaReader};
use super::huge::HugeWords;
use super::result::ResultValues;
use super::scan::{RowGroupConsumer, RowGroupPages, scan_row_groups};
use super::{Error, Literals, QueryContext};

pub const STATEMENT: &str = include_str!("statements/idle_customers.sql");

/// The size of a miniblock of delta-packed values, so a batch is unpacked
/// in whole miniblocks.
const BATCH_ROWS: usize = 2048;

/// Stands in the table of country codes for a code that is not asked for.
const NO_GROUP: u8 = u8::MAX;

/// How many customer keys one range of the set covers: what 16 bits tell
/// apart, and few enough that a range's bits are 8 KiB.
const KEYS_PER_RANGE: usize = 1 << 16;
const WORDS_PER_RANGE: usize = KEYS_PER_RANGE / 64;

/// How many keys of one range a worker gathers before it marks them.
const KEYS_PER_MARKING: usize = 1024;

/// One bit per customer key, set for a customer with an order. Shared by
/// the workers.
///
/// The set is larger than a processor's own cache and the orders' customer
/// keys are in no order, so marking each key as it is read would wait for
/// memory once a key. The keys are instead marked a range of the set at a
/// time.
struct CustomersWithOrders(HugeWords);

impl CustomersWithOrders {
    /// A set for the keys up to `largest_key`, in whole ranges.
    fn new(largest_key: u32) -> Result<Self, Error> {
        let range_count = largest_key as usize / KEYS_PER_RANGE + 1;
        Ok(Self(HugeWords::new(range_count * WORDS_PER_RANGE)?))
    }

    fn count_ranges(&self) -> usize {
        self.0.as_slice().len() / WORDS_PER_RANGE
    }

    #[inline(always)]
    fn contains(&self, customer_key: u32) -> bool {
        self.0
            .as_slice()
            .get(customer_key as usize / 64)
            .is_some_and(|word| word.load(Ordering::Relaxed) >> (customer_key % 64) & 1 != 0)
    }

    /// Marks the keys of range `range` whose distances from the range's
    /// first key are `offsets`.
    fn insert_range(&self, range: usize, offsets: &[u16]) {
        let words = &self.0.as_slice()[range * WORDS_PER_RANGE..][..WORDS_PER_RANGE];
        for word in (0..WORDS_PER_RANGE).step_by(8) {
            prefetch_at(words, word);
        }
        for offset in offsets {
            let word = &words[usize::from(offset >> 6)];
            let bit = 1u64 << (offset & 63);
            // Most customers with an order have many: the bit is usually
            // set, and a set bit is not written again.
            if word.load(Ordering::Relaxed) & bit == 0 {
                word.fetch_or(bit, Ordering::Relaxed);
            }
        }
    }
}

/// Marks the customer of every order.
struct OrderConsumer {
    customer_key: usize,
    customers_with_orders: Arc<CustomersWithOrders>,
    /// Per range of the set, room for [`KEYS_PER_MARKING`] keys read and
    /// not yet marked, as distances from the range's first key. Empty until
    /// the first row group.
    pending_offsets: Vec<u16>,
    /// Per range: how many of its pending keys are there.
    pending_counts: Vec<u32>,
}

impl RowGroupConsumer for OrderConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.customer_key)?;
        if lowest_key < 0 || highest_key > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a customer key does not fit 32 bits".into(),
            ));
        }
        let range_count = self.customers_with_orders.count_ranges();
        self.pending_offsets
            .resize(range_count * KEYS_PER_MARKING, 0);
        self.pending_counts.resize(range_count, 0);
        let mut reader = DeltaReader::new(row_group.column(self.customer_key)?)?;
        let mut keys = [0u32; BATCH_ROWS];
        let mut rows_left = row_group.row_count();
        while rows_left > 0 {
            let count = rows_left.min(BATCH_ROWS);
            rows_left -= count;
            let keys = &mut keys[..count];
            reader.read_u32(keys);
            for key in keys.iter() {
                let range = *key as usize / KEYS_PER_RANGE;
                // An order of a customer past the last one marks nobody.
                let Some(pending) = self.pending_counts.get_mut(range) else {
                    continue;
                };
                let first = range * KEYS_PER_MARKING;
                self.pending_offsets[first + *pending as usize] = *key as u16;
                *pending += 1;
                if *pending as usize == KEYS_PER_MARKING {
                    *pending = 0;
                    self.customers_with_orders.insert_range(
                        range,
                        &self.pending_offsets[first..first + KEYS_PER_MARKING],
                    );
                }
            }
        }
        Ok(())
    }

    fn finish(&mut self) {
        for (range, pending) in self.pending_counts.iter().enumerate() {
            let first = range * KEYS_PER_MARKING;
            self.customers_with_orders.insert_range(
                range,
                &self.pending_offsets[first..first + *pending as usize],
            );
        }
        // Given back here, by the worker, and not when the consumers are
        // dropped one after the other.
        self.pending_offsets = Vec::new();
        self.pending_counts = Vec::new();
    }
}

/// Sums the balances the average is taken over, and keeps those of the
/// customers without orders.
struct CustomerConsumer {
    key: usize,
    phone: usize,
    balance: usize,
    /// By the two bytes of a country code: its place among the codes asked
    /// for, or [`NO_GROUP`].
    group_of_code: Arc<Vec<u8>>,
    /// A balance counts when it is above this, in the column's smallest
    /// units.
    min_balance: i64,
    customers_with_orders: Arc<CustomersWithOrders>,
    balance_sum: i64,
    balance_count: i64,
    /// Per country code asked for: the balances that count of its customers
    /// without orders.
    balances_of_group: Vec<Vec<i32>>,
    keys: Vec<u32>,
    balances: Vec<u32>,
}

impl RowGroupConsumer for CustomerConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.key)?;
        if lowest_key < 0 || highest_key > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a customer key does not fit 32 bits".into(),
            ));
        }
        let (lowest_balance, highest_balance) = row_group.read_integer_bounds(self.balance)?;
        if lowest_balance < i64::from(i32::MIN) || highest_balance > i64::from(i32::MAX) {
            return Err(Error::Unsupported("a balance does not fit 32 bits".into()));
        }
        self.keys.resize(rows, 0);
        DeltaReader::new(row_group.column(self.key)?)?.read_u32(&mut self.keys);
        // The low 32 bits of a balance, which are the balance.
        self.balances.resize(rows, 0);
        DeltaReader::new(row_group.column(self.balance)?)?.read_u32(&mut self.balances);
        let phones = ByteArrayChunk::read(row_group.column(self.phone)?)?;

        for (row, phone) in phones.iter().enumerate() {
            let &[first, second, ..] = phone else {
                continue;
            };
            let group = self.group_of_code[usize::from(u16::from_le_bytes([first, second]))];
            let balance = self.balances[row] as i32;
            if group == NO_GROUP || i64::from(balance) <= self.min_balance {
                continue;
            }
            self.balance_sum += i64::from(balance);
            self.balance_count += 1;
            if !self.customers_with_orders.contains(self.keys[row]) {
                self.balances_of_group[usize::from(group)].push(balance);
            }
        }
        Ok(())
    }
}

/// The statement's constants: the country codes, given twice, and the
/// balance the averaged balances are above.
pub fn run(context: &QueryContext<'_>, literals: &Literals) -> Result<RecordBatch, Error> {
    const CODE_COUNT: usize = 7;
    for (index, expected) in [(0, "1"), (1, "2"), (2, "1"), (3, "2"), (12, "1"), (13, "2")] {
        literals.expect(index, expected)?;
    }
    let mut codes: Vec<&str> = (4..4 + CODE_COUNT)
        .map(|index| literals.read_text(index))
        .collect();
    let mut codes_averaged: Vec<&str> = (14..14 + CODE_COUNT)
        .map(|index| literals.read_text(index))
        .collect();
    codes.sort_unstable();
    codes.dedup();
    codes_averaged.sort_unstable();
    codes_averaged.dedup();
    if codes != codes_averaged {
        return Err(Error::Unsupported(
            "the average is taken over other country codes than are counted".into(),
        ));
    }
    let mut group_of_code = vec![NO_GROUP; 1 << 16];
    for (group, code) in codes.iter().enumerate() {
        let &[first, second] = code.as_bytes() else {
            return Err(Error::Unsupported(format!(
                "the country code {code} is not two bytes"
            )));
        };
        if !first.is_ascii() || !second.is_ascii() {
            return Err(Error::Unsupported(format!(
                "the country code {code} is not two characters"
            )));
        }
        group_of_code[usize::from(u16::from_le_bytes([first, second]))] = group as u8;
    }
    let group_of_code = Arc::new(group_of_code);

    let customers = context.load_table("customer")?;
    let customer_key = context.find_column(&customers, "c_custkey")?;
    let phone = context.find_column(&customers, "c_phone")?;
    let balance = context.find_column(&customers, "c_acctbal")?;
    let balance_scale = context.find_scale(&customers, balance)?;
    let min_balance = literals.read_decimal(11, balance_scale)?;
    let mut largest_key = 0;
    for row_group in customers.row_groups() {
        let (lowest, highest) = RowGroupPages::read_bounds_of(row_group, customer_key)?;
        if lowest < 0 || highest > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a customer key does not fit 32 bits".into(),
            ));
        }
        largest_key = largest_key.max(highest);
    }
    let customers_with_orders = Arc::new(CustomersWithOrders::new(largest_key as u32)?);

    let orders = context.load_table("orders")?;
    let order_customer = context.find_column(&orders, "o_custkey")?;
    scan_row_groups(context.dispatcher, &orders, &[order_customer], || {
        OrderConsumer {
            customer_key: order_customer,
            customers_with_orders: Arc::clone(&customers_with_orders),
            pending_offsets: Vec::new(),
            pending_counts: Vec::new(),
        }
    })?;

    let consumers = scan_row_groups(
        context.dispatcher,
        &customers,
        &[customer_key, phone, balance],
        || CustomerConsumer {
            key: customer_key,
            phone,
            balance,
            group_of_code: Arc::clone(&group_of_code),
            min_balance,
            customers_with_orders: Arc::clone(&customers_with_orders),
            balance_sum: 0,
            balance_count: 0,
            balances_of_group: vec![Vec::new(); codes.len()],
            keys: Vec::new(),
            balances: Vec::new(),
        },
    )?;
    let balance_sum: i64 = consumers.iter().map(|consumer| consumer.balance_sum).sum();
    let balance_count: i64 = consumers
        .iter()
        .map(|consumer| consumer.balance_count)
        .sum();
    // A balance is above the average when it is above the sum divided by
    // the count, rounded down. Without a balance to average there is no
    // average to be above.
    let smallest_counted = if balance_count > 0 {
        balance_sum.div_euclid(balance_count) + 1
    } else {
        i64::MAX
    };

    let mut result_codes = Vec::new();
    let mut customer_counts = Vec::new();
    let mut balance_totals = Vec::new();
    for (group, code) in codes.iter().enumerate() {
        let mut customer_count = 0i64;
        let mut balance_total = 0i64;
        for consumer in &consumers {
            for balance in &consumer.balances_of_group[group] {
                let is_counted = i64::from(*balance) >= smallest_counted;
                customer_count += i64::from(is_counted);
                balance_total += if is_counted { i64::from(*balance) } else { 0 };
            }
        }
        if customer_count > 0 {
            result_codes.push(code.to_string());
            customer_counts.push(customer_count);
            balance_totals.push(i128::from(balance_total));
        }
    }
    ResultValues::build_batch(
        context.result_columns,
        vec![
            ResultValues::Text(result_codes),
            ResultValues::Int64(customer_counts),
            ResultValues::Decimal(balance_totals),
        ],
    )
}
