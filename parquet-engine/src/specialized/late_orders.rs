//! The orders of a date range that have a line item received after the day
//! it was committed for, counted per order priority.
//!
//! Few orders fall in the range, and orders and line items are both stored
//! in order of the order key. So the orders in range are listed first, and
//! each row group of line items then looks only at the rows of the listed
//! orders in its key range, an order's rows only until one is late.

use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;

use super::ascending::AscendingKeys;
use super::columns::{IndexPicker, IndexReader};
use super::result::ResultValues;
use super::scan::{RowGroupConsumer, RowGroupPages, scan_row_groups};
use super::{Error, Literals, QueryContext};

pub const STATEMENT: &str = include_str!("statements/late_orders.sql");

/// A multiple of the longest run of bit-packed indices a page holds under
/// one header (63 groups of 8), so a column of full runs is unpacked in whole
/// runs.
const BATCH_ROWS: usize = 4 * 504;

/// The priorities met so far, each known to every worker by its place here.
struct PriorityCodes(Mutex<Vec<Vec<u8>>>);

impl PriorityCodes {
    fn find_code(&self, priority: &[u8]) -> Result<u8, Error> {
        let mut priorities = self.0.lock().unwrap();
        let code = match priorities.iter().position(|known| known == priority) {
            Some(code) => code,
            None => {
                priorities.push(priority.to_vec());
                priorities.len() - 1
            }
        };
        u8::try_from(code).map_err(|_| Error::Unsupported("more than 256 priorities".into()))
    }
}

/// The orders in range of one row group of orders, in key order.
struct OrderRun {
    /// What each of `key_offsets` is counted from.
    base_key: i64,
    key_offsets: Vec<u32>,
    /// Each order's priority, as its code.
    priorities: Vec<u8>,
}

impl OrderRun {
    fn read_key(&self, order: usize) -> i64 {
        self.base_key + i64::from(self.key_offsets[order])
    }

    fn read_first_key(&self) -> i64 {
        self.read_key(0)
    }

    fn read_last_key(&self) -> i64 {
        self.read_key(self.key_offsets.len() - 1)
    }
}

/// Lists the orders whose date is in the range.
struct OrderConsumer {
    order_key: usize,
    date: usize,
    priority: usize,
    /// The range's first day and the day after its last, in days since
    /// 1970-01-01.
    first_date: i32,
    end_date: i32,
    codes: Arc<PriorityCodes>,
    runs: Vec<OrderRun>,
    rows_in_range: Vec<usize>,
    priority_indices: Vec<u8>,
}

impl RowGroupConsumer for OrderConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        let date_chunk = row_group.column(self.date)?;
        let dates = date_chunk.read_i32_dictionary()?;
        let is_in_range: Vec<bool> = dates
            .iter()
            .map(|date| (self.first_date..self.end_date).contains(date))
            .collect();
        if !is_in_range.contains(&true) {
            return Ok(());
        }

        // Every row is written here and kept if its date is in range, so
        // that no branch depends on the data.
        self.rows_in_range.resize(rows + 1, 0);
        let mut in_range_count = 0;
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
            for (row, date_index) in date_indices.iter().enumerate() {
                self.rows_in_range[in_range_count] = batch_start + row;
                in_range_count += usize::from(is_in_range[usize::from(*date_index)]);
            }
            batch_start += count;
        }
        let rows_in_range = &self.rows_in_range[..in_range_count];
        let Some(last_row) = rows_in_range.last() else {
            return Ok(());
        };

        // Keys are kept as their distance from the row group's lowest, in
        // 32 bits.
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.order_key)?;
        if !(0..1 << 31).contains(&highest_key.wrapping_sub(lowest_key)) {
            return Err(Error::Unsupported(
                "a row group's order keys span more than 31 bits".into(),
            ));
        }
        let mut keys = AscendingKeys::new(row_group.column(self.order_key)?, lowest_key)?;
        let key_offsets = rows_in_range
            .iter()
            .map(|row| keys.read_at(*row))
            .collect::<Result<Vec<u32>, Error>>()?;
        if !key_offsets.windows(2).all(|pair| pair[0] < pair[1]) {
            return Err(Error::Unsupported("two orders share a key".into()));
        }

        let priority_chunk = row_group.column(self.priority)?;
        let code_of_index: Vec<u8> = priority_chunk
            .read_byte_array_dictionary()?
            .iter()
            .map(|priority| self.codes.find_code(priority))
            .collect::<Result<_, _>>()?;
        self.priority_indices.resize(last_row + 1, 0);
        IndexReader::new(priority_chunk, 8)?.read(&mut self.priority_indices);
        let priorities = rows_in_range
            .iter()
            .map(|row| {
                code_of_index
                    .get(usize::from(self.priority_indices[*row]))
                    .copied()
                    .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))
            })
            .collect::<Result<_, _>>()?;
        self.runs.push(OrderRun {
            base_key: lowest_key,
            key_offsets,
            priorities,
        });
        Ok(())
    }
}

/// An order at either end of a row group of line items, which may have more
/// line items in the neighbouring row group.
struct EndOrder {
    key: i64,
    priority: u8,
    has_late_line: bool,
}

/// A listed order found among a row group's line items.
struct FoundOrder {
    key: i64,
    priority: u8,
    first_row: usize,
    lines: usize,
}

/// Counts, per priority, the listed orders with a late line item.
struct LineItemConsumer {
    order_key: usize,
    commit_date: usize,
    receipt_date: usize,
    /// The orders in range. Keys ascend inside a run and from one run to
    /// the next.
    runs: Arc<Vec<OrderRun>>,
    /// By priority code, of the orders that lie inside one row group.
    count_of_priority: Box<[i64; 256]>,
    end_orders: Vec<EndOrder>,
    found: Vec<FoundOrder>,
}

impl RowGroupConsumer for LineItemConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.order_key)?;
        // Keys are compared as their distance from the row group's lowest,
        // in 32 bits.
        if !(0..1 << 31).contains(&highest_key.wrapping_sub(lowest_key)) {
            return Err(Error::Unsupported(
                "a row group's order keys span more than 31 bits".into(),
            ));
        }
        let first_run = self
            .runs
            .partition_point(|run| run.read_last_key() < lowest_key);
        if self
            .runs
            .get(first_run)
            .is_none_or(|run| run.read_first_key() > highest_key)
        {
            return Ok(());
        }
        let commit_chunk = row_group.column(self.commit_date)?;
        let receipt_chunk = row_group.column(self.receipt_date)?;
        let mut commit_picker = IndexPicker::new(commit_chunk)?;
        let mut receipt_picker = IndexPicker::new(receipt_chunk)?;

        // Each listed order is first found among the keys. Its dates are
        // asked for then and looked at once all orders are found, so that
        // the waits for them overlap.
        self.found.clear();
        let mut keys = AscendingKeys::new(row_group.column(self.order_key)?, lowest_key)?;
        'runs: for run in &self.runs[first_run..] {
            if run.read_first_key() > highest_key {
                break;
            }
            let first_order = run
                .key_offsets
                .partition_point(|offset| run.base_key + i64::from(*offset) < lowest_key);
            for order in first_order..run.key_offsets.len() {
                let key = run.read_key(order);
                if key > highest_key {
                    break 'runs;
                }
                let (first_row, lines) = keys.seek((key - lowest_key) as u32)?;
                if lines == 0 {
                    if first_row == rows {
                        break 'runs;
                    }
                    continue;
                }
                commit_picker.prefetch(first_row);
                receipt_picker.prefetch(first_row);
                self.found.push(FoundOrder {
                    key,
                    priority: run.priorities[order],
                    first_row,
                    lines,
                });
            }
        }

        let commit_dates = commit_chunk.read_i32_dictionary()?;
        let receipt_dates = receipt_chunk.read_i32_dictionary()?;
        let past_dictionary = || Error::Unsupported("an index points past its dictionary".into());
        for order in &self.found {
            // An order's line items are looked at until one is late.
            let mut has_late_line = false;
            let mut row = order.first_row;
            while row < order.first_row + order.lines && !has_late_line {
                let commit_date = *commit_dates
                    .get(commit_picker.pick(row) as usize)
                    .ok_or_else(past_dictionary)?;
                let receipt_date = *receipt_dates
                    .get(receipt_picker.pick(row) as usize)
                    .ok_or_else(past_dictionary)?;
                has_late_line = commit_date < receipt_date;
                row += 1;
            }
            // An order at either end may have more line items in the
            // neighbouring row group.
            if order.first_row == 0 || order.first_row + order.lines == rows {
                self.end_orders.push(EndOrder {
                    key: order.key,
                    priority: order.priority,
                    has_late_line,
                });
            } else {
                self.count_of_priority[usize::from(order.priority)] += i64::from(has_late_line);
            }
        }
        Ok(())
    }
}

/// The statement's constants: the first day of the range, twice, and its
/// length in months.
pub fn run(context: &QueryContext<'_>, literals: &Literals) -> Result<RecordBatch, Error> {
    let first_date = literals.read_date(0)?;
    let end_date = literals.read_date_after_months(1, literals.read_integer(2)?)?;

    let codes = Arc::new(PriorityCodes(Mutex::new(Vec::new())));
    // The line items' row groups are listed while the orders are read.
    let (line_items, runs) = std::thread::scope(|scope| {
        let line_items = scope.spawn(|| context.load_table("lineitem"));
        let list_orders = || -> Result<Vec<OrderRun>, Error> {
            let orders = context.load_table("orders")?;
            let orders_key = context.find_column(&orders, "o_orderkey")?;
            let date = context.find_column(&orders, "o_orderdate")?;
            let priority = context.find_column(&orders, "o_orderpriority")?;
            let consumers = scan_row_groups(
                context.dispatcher,
                &orders,
                &[orders_key, date, priority],
                || OrderConsumer {
                    order_key: orders_key,
                    date,
                    priority,
                    first_date,
                    end_date,
                    codes: Arc::clone(&codes),
                    runs: Vec::new(),
                    rows_in_range: Vec::new(),
                    priority_indices: Vec::new(),
                },
            )?;
            let mut runs: Vec<OrderRun> = consumers
                .into_iter()
                .flat_map(|consumer| consumer.runs)
                .collect();
            runs.sort_unstable_by_key(OrderRun::read_first_key);
            if !runs
                .windows(2)
                .all(|pair| pair[0].read_last_key() < pair[1].read_first_key())
            {
                return Err(Error::Unsupported(
                    "two row groups of orders overlap in their keys".into(),
                ));
            }
            Ok(runs)
        };
        let runs = list_orders();
        let line_items = line_items
            .join()
            .expect("listing row groups does not panic");
        (line_items, runs)
    });
    let runs = Arc::new(runs?);
    let line_items = line_items?;
    let line_order_key = context.find_column(&line_items, "l_orderkey")?;
    let commit_date = context.find_column(&line_items, "l_commitdate")?;
    let receipt_date = context.find_column(&line_items, "l_receiptdate")?;
    let consumers = scan_row_groups(
        context.dispatcher,
        &line_items,
        &[line_order_key, commit_date, receipt_date],
        || LineItemConsumer {
            order_key: line_order_key,
            commit_date,
            receipt_date,
            runs: Arc::clone(&runs),
            count_of_priority: Box::new([0; 256]),
            end_orders: Vec::new(),
            found: Vec::new(),
        },
    )?;
    let mut count_of_priority = [0i64; 256];
    let mut end_orders = Vec::new();
    for consumer in consumers {
        for (total, count) in count_of_priority
            .iter_mut()
            .zip(consumer.count_of_priority.iter())
        {
            *total += count;
        }
        end_orders.extend(consumer.end_orders);
    }
    // An order at the end of one row group and the start of the next is one
    // order.
    end_orders.sort_unstable_by_key(|order| order.key);
    for parts in end_orders.chunk_by(|one, other| one.key == other.key) {
        let has_late_line = parts.iter().any(|part| part.has_late_line);
        count_of_priority[usize::from(parts[0].priority)] += i64::from(has_late_line);
    }

    let priorities = codes.0.lock().unwrap();
    let mut counted: Vec<(&[u8], i64)> = priorities
        .iter()
        .map(Vec::as_slice)
        .zip(count_of_priority)
        .filter(|(_, count)| *count > 0)
        .collect();
    counted.sort_unstable();
    ResultValues::build_batch(
        context.result_columns,
        vec![
            ResultValues::Text(
                counted
                    .iter()
                    .map(|(priority, _)| String::from_utf8_lossy(priority).into_owned())
                    .collect(),
            ),
            ResultValues::Int64(counted.iter().map(|(_, count)| *count).collect()),
        ],
    )
}
