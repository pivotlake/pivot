//! Sums of price, discounted price and charge per return flag and line
//! status, over the line items shipped up to a cutoff date.
//!
//! The six low-cardinality columns are dictionary encoded, so a row is
//! reduced to its dictionary indices: its price, its quantity and a count of
//! one are added to a bucket keyed by the indices of flag, status, discount
//! and tax. The arithmetic the statement asks for is done once per bucket
//! when a row group ends, on the dictionary values. Everything a row touches
//! (the batch being decoded and the buckets) stays in the first-level cache.

use arrow_array::RecordBatch;

use super::columns::{DeltaReader, IndexReader};
use super::result::ResultValues;
use super::scan::{RowGroupConsumer, RowGroupPages, scan_row_groups};
use super::{Error, Literals, QueryContext};

pub const STATEMENT: &str = include_str!("statements/pricing_summary.sql");

/// A multiple of the longest run of bit-packed indices a page holds under
/// one header (63 groups of 8), so a column of full runs is unpacked in whole
/// runs.
const BATCH_ROWS: usize = 4 * 504;

#[derive(Clone, Copy, Default)]
#[repr(C)]
struct Bucket {
    price: u64,
    /// The row count in the low 32 bits, the quantities' sum in the high.
    quantity_and_rows: u64,
}

#[derive(Clone, Default)]
struct Sums {
    quantity: i128,
    price: i128,
    discounted_price: i128,
    charge: i128,
    discount: i128,
    rows: u64,
}

impl Sums {
    fn add(&mut self, other: &Sums) {
        self.quantity += other.quantity;
        self.price += other.price;
        self.discounted_price += other.discounted_price;
        self.charge += other.charge;
        self.discount += other.discount;
        self.rows += other.rows;
    }
}

struct Group {
    return_flag: Vec<u8>,
    line_status: Vec<u8>,
    sums: Sums,
}

#[derive(Default)]
struct Groups(Vec<Group>);

impl Groups {
    fn add(&mut self, return_flag: &[u8], line_status: &[u8], sums: &Sums) {
        let found = self
            .0
            .iter_mut()
            .find(|group| group.return_flag == return_flag && group.line_status == line_status);
        match found {
            Some(group) => group.sums.add(sums),
            None => self.0.push(Group {
                return_flag: return_flag.to_vec(),
                line_status: line_status.to_vec(),
                sums: sums.clone(),
            }),
        }
    }
}

#[derive(Clone, Copy)]
struct Columns {
    quantity: usize,
    price: usize,
    discount: usize,
    tax: usize,
    return_flag: usize,
    line_status: usize,
    ship_date: usize,
}

struct Consumer {
    columns: Columns,
    last_ship_date: i32,
    groups: Groups,
    buckets: Vec<Bucket>,
    /// By ship date index: 1 for a date up to the cutoff, 0 for a later one.
    is_counted: Vec<u8>,
}

impl RowGroupConsumer for Consumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let quantity_chunk = row_group.column(self.columns.quantity)?;
        let price_chunk = row_group.column(self.columns.price)?;
        let discount_chunk = row_group.column(self.columns.discount)?;
        let tax_chunk = row_group.column(self.columns.tax)?;
        let return_flag_chunk = row_group.column(self.columns.return_flag)?;
        let line_status_chunk = row_group.column(self.columns.line_status)?;
        let ship_date_chunk = row_group.column(self.columns.ship_date)?;

        let quantities = quantity_chunk.read_i64_dictionary()?;
        let discounts = discount_chunk.read_i64_dictionary()?;
        let taxes = tax_chunk.read_i64_dictionary()?;
        let return_flags = return_flag_chunk.read_byte_array_dictionary()?;
        let line_statuses = line_status_chunk.read_byte_array_dictionary()?;
        let ship_dates = ship_date_chunk.read_i32_dictionary()?;

        // A bucket per flag, status, discount and tax, after one that takes
        // the rows shipped after the cutoff and is never read back.
        let group_count = return_flags.len() * line_statuses.len();
        let bucket_count = group_count * discounts.len() * taxes.len();
        let ship_date_bits = ship_dates.len().next_power_of_two().trailing_zeros();
        if [&quantities, &discounts, &taxes]
            .iter()
            .any(|dictionary| dictionary.len() > 256)
            || return_flags.len() > 256
            || line_statuses.len() > 256
            || bucket_count > usize::from(u16::MAX)
            || ship_date_bits > 16
        {
            return Err(Error::Unsupported(
                "a dictionary has more entries than the buckets are keyed for".into(),
            ));
        }
        let (lowest_price, highest_price) = row_group.read_integer_bounds(self.columns.price)?;
        if lowest_price < 0 || highest_price > i64::from(u32::MAX) {
            return Err(Error::Unsupported("a price does not fit 32 bits".into()));
        }
        // A bucket's quantities are summed in 32 bits, so the buckets are
        // folded into the groups before that many rows could overflow them.
        let largest_quantity = quantities.iter().copied().max().unwrap_or(0);
        if quantities.iter().any(|&quantity| quantity < 0) {
            return Err(Error::Unsupported("a negative quantity".into()));
        }
        let rows_per_fold = (u64::from(u32::MAX) / largest_quantity.max(1) as u64) as usize
            / BATCH_ROWS
            * BATCH_ROWS;
        if rows_per_fold == 0 {
            return Err(Error::Unsupported(
                "a quantity too large to sum in 32 bits".into(),
            ));
        }
        let mut quantity_and_row = [0u64; 256];
        for (packed, quantity) in quantity_and_row.iter_mut().zip(&quantities) {
            *packed = ((*quantity as u64) << 32) | 1;
        }

        self.buckets.clear();
        self.buckets.resize(bucket_count + 1, Bucket::default());
        self.is_counted.clear();
        self.is_counted.resize(1 << ship_date_bits, 0);
        for (is_counted, date) in self.is_counted.iter_mut().zip(&ship_dates) {
            *is_counted = u8::from(*date <= self.last_ship_date);
        }

        let mut quantity_reader = IndexReader::new(quantity_chunk, 8)?;
        let mut discount_reader = IndexReader::new(discount_chunk, 8)?;
        let mut tax_reader = IndexReader::new(tax_chunk, 8)?;
        let mut return_flag_reader = IndexReader::new(return_flag_chunk, 8)?;
        let mut line_status_reader = IndexReader::new(line_status_chunk, 8)?;
        let mut ship_date_reader = IndexReader::new(ship_date_chunk, ship_date_bits)?;
        let mut price_reader = DeltaReader::new(price_chunk)?;

        let mut quantity = [0u8; BATCH_ROWS];
        let mut discount = [0u8; BATCH_ROWS];
        let mut tax = [0u8; BATCH_ROWS];
        let mut return_flag = [0u8; BATCH_ROWS];
        let mut line_status = [0u8; BATCH_ROWS];
        let mut ship_date = [0u16; BATCH_ROWS];
        let mut price = [0u32; BATCH_ROWS];
        let mut key = [0u16; BATCH_ROWS];

        let line_status_count = line_statuses.len() as u16;
        let discount_count = discounts.len() as u16;
        let tax_count = taxes.len() as u16;
        let mut rows_left = row_group.row_count();
        let mut rows_until_fold = rows_per_fold;
        while rows_left > 0 {
            let rows = rows_left.min(BATCH_ROWS);
            rows_left -= rows;
            quantity_reader.read(&mut quantity[..rows]);
            discount_reader.read(&mut discount[..rows]);
            tax_reader.read(&mut tax[..rows]);
            return_flag_reader.read(&mut return_flag[..rows]);
            line_status_reader.read(&mut line_status[..rows]);
            ship_date_reader.read(&mut ship_date[..rows]);
            price_reader.read_u32(&mut price[..rows]);

            // An index past its dictionary would form a key past the buckets.
            let find_largest = |indices: &[u8]| indices.iter().fold(0u8, |a, &b| a.max(b));
            let largest_ship_date = ship_date[..rows].iter().fold(0u16, |a, &b| a.max(b));
            if usize::from(find_largest(&quantity[..rows])) >= quantities.len()
                || usize::from(find_largest(&discount[..rows])) >= discounts.len()
                || usize::from(find_largest(&tax[..rows])) >= taxes.len()
                || usize::from(find_largest(&return_flag[..rows])) >= return_flags.len()
                || usize::from(find_largest(&line_status[..rows])) >= line_statuses.len()
                || usize::from(largest_ship_date) >= ship_dates.len()
            {
                return Err(Error::Unsupported(
                    "an index points past its dictionary".into(),
                ));
            }

            for row in 0..rows {
                let group =
                    u16::from(return_flag[row]) * line_status_count + u16::from(line_status[row]);
                key[row] = (group * discount_count + u16::from(discount[row])) * tax_count
                    + u16::from(tax[row])
                    + 1;
            }
            let buckets = self.buckets.as_mut_slice();
            let is_counted = self.is_counted.as_slice();
            let batch = key[..rows]
                .iter()
                .zip(&ship_date[..rows])
                .zip(&price[..rows])
                .zip(&quantity[..rows]);
            for (((key, ship_date), price), quantity) in batch {
                // SAFETY: the ship date index was just checked to be inside
                // its dictionary, which the flags are at least as long as.
                // The other indices were checked the same way, so the key is
                // at most `bucket_count`, one less than there are buckets.
                let bucket = unsafe {
                    let is_counted = *is_counted.get_unchecked(usize::from(*ship_date));
                    buckets.get_unchecked_mut(usize::from(*key) * usize::from(is_counted))
                };
                bucket.price += u64::from(*price);
                bucket.quantity_and_rows += quantity_and_row[usize::from(*quantity)];
            }

            rows_until_fold -= rows;
            if rows_until_fold > 0 && rows_left > 0 {
                continue;
            }
            rows_until_fold = rows_per_fold;
            let mut sums = vec![Sums::default(); group_count];
            for (key, bucket) in self.buckets[1..].iter().enumerate() {
                let tax = taxes[key % taxes.len()];
                let discount = discounts[key / taxes.len() % discounts.len()];
                let group = &mut sums[key / (taxes.len() * discounts.len())];
                let rows = bucket.quantity_and_rows & u64::from(u32::MAX);
                let price = i128::from(bucket.price);
                let discounted = price * i128::from(100 - discount);
                group.quantity += i128::from(bucket.quantity_and_rows >> 32);
                group.price += price;
                group.discounted_price += discounted;
                group.charge += discounted * i128::from(100 + tax);
                group.discount += i128::from(rows) * i128::from(discount);
                group.rows += rows;
            }
            for (group, sums) in sums.iter().enumerate().filter(|(_, sums)| sums.rows > 0) {
                self.groups.add(
                    return_flags[group / line_statuses.len()],
                    line_statuses[group % line_statuses.len()],
                    sums,
                );
            }
            self.buckets.fill(Bucket::default());
        }
        Ok(())
    }
}

/// The statement's constants: the three ones its price arithmetic is written
/// with, then the date and the days taken off it that give the cutoff.
pub fn run(context: &QueryContext<'_>, literals: &Literals) -> Result<RecordBatch, Error> {
    for index in 0..3 {
        literals.expect(index, "1")?;
    }
    let days_before = i32::try_from(literals.read_integer(4)?)
        .map_err(|_| Error::Unsupported("the interval is too long".into()))?;
    let last_ship_date = literals.read_date(3)? - days_before;
    let table = context.load_table("lineitem")?;
    let find = |name: &str| context.find_column(&table, name);
    let columns = Columns {
        quantity: find("l_quantity")?,
        price: find("l_extendedprice")?,
        discount: find("l_discount")?,
        tax: find("l_tax")?,
        return_flag: find("l_returnflag")?,
        line_status: find("l_linestatus")?,
        ship_date: find("l_shipdate")?,
    };
    let projected = [
        columns.quantity,
        columns.price,
        columns.discount,
        columns.tax,
        columns.return_flag,
        columns.line_status,
        columns.ship_date,
    ];
    let consumers = scan_row_groups(context.dispatcher, &table, &projected, || Consumer {
        columns,
        last_ship_date,
        groups: Groups::default(),
        buckets: Vec::new(),
        is_counted: Vec::new(),
    })?;

    let mut groups = Groups::default();
    for consumer in consumers {
        for group in consumer.groups.0 {
            groups.add(&group.return_flag, &group.line_status, &group.sums);
        }
    }
    let mut groups = groups.0;
    groups.sort_by(|left, right| {
        (&left.return_flag, &left.line_status).cmp(&(&right.return_flag, &right.line_status))
    });

    let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
    let average = |sum: i128, rows: u64| (sum as f64 / 100.0) / rows as f64;
    let sums = |read: fn(&Sums) -> i128| groups.iter().map(|group| read(&group.sums)).collect();
    let averages = |read: fn(&Sums) -> i128| {
        groups
            .iter()
            .map(|group| average(read(&group.sums), group.sums.rows))
            .collect()
    };
    ResultValues::build_batch(
        context.result_columns,
        vec![
            ResultValues::Text(
                groups
                    .iter()
                    .map(|group| text(&group.return_flag))
                    .collect(),
            ),
            ResultValues::Text(
                groups
                    .iter()
                    .map(|group| text(&group.line_status))
                    .collect(),
            ),
            ResultValues::Decimal(sums(|sums| sums.quantity)),
            ResultValues::Decimal(sums(|sums| sums.price)),
            ResultValues::Decimal(sums(|sums| sums.discounted_price)),
            ResultValues::Decimal(sums(|sums| sums.charge)),
            ResultValues::Float64(averages(|sums| sums.quantity)),
            ResultValues::Float64(averages(|sums| sums.price)),
            ResultValues::Float64(averages(|sums| sums.discount)),
            ResultValues::Int64(groups.iter().map(|group| group.sums.rows as i64).collect()),
        ],
    )
}
