//! The suppliers of one nation who alone kept an order waiting: for each,
//! the number of their late line items in orders of a given status that
//! have other suppliers, none of whom was late.
//!
//! Line items are stored in order of their order key, so an order's line
//! items are a run of rows. One pass over the line items sums up each order
//! as it goes and keeps those that only waited for one of the nation's
//! suppliers; these are then looked up in the orders for their status.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ahash::{HashMap, HashMapExt};
use arrow_array::RecordBatch;

use super::columns::{ByteArrayChunk, DeltaReader, IndexReader};
use super::result::ResultValues;
use super::scan::{RowGroupConsumer, RowGroupPages, scan_row_groups};
use super::{Error, Literals, QueryContext};

pub const STATEMENT: &str = include_str!("statements/waiting_suppliers.sql");

/// A multiple of the longest run of bit-packed indices a page holds under
/// one header (63 groups of 8), so a column of full runs is unpacked in whole
/// runs.
const BATCH_ROWS: usize = 4 * 504;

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

/// Reads the key and name of the suppliers of the given nations.
struct SupplierConsumer {
    key: usize,
    nation: usize,
    name: usize,
    nations: Arc<Vec<i64>>,
    /// Per row group with any: its suppliers of those nations, in row order.
    suppliers: Vec<Vec<(u32, String)>>,
}

impl RowGroupConsumer for SupplierConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.key)?;
        if lowest_key < 0 || highest_key > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a supplier key does not fit 32 bits".into(),
            ));
        }
        let mut keys = vec![0u32; rows];
        DeltaReader::new(row_group.column(self.key)?)?.read_u32(&mut keys);
        let nation_chunk = row_group.column(self.nation)?;
        let is_wanted_nation: Vec<bool> = nation_chunk
            .read_i64_dictionary()?
            .iter()
            .map(|nation| self.nations.contains(nation))
            .collect();
        let mut nation_indices = vec![0u8; rows];
        IndexReader::new(nation_chunk, 8)?.read(&mut nation_indices);
        let names = ByteArrayChunk::read(row_group.column(self.name)?)?;
        let mut suppliers = Vec::new();
        for (row, nation_index) in nation_indices.into_iter().enumerate() {
            let is_wanted = *is_wanted_nation
                .get(usize::from(nation_index))
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            if is_wanted {
                let name = String::from_utf8_lossy(names.read_value(row)).into_owned();
                suppliers.push((keys[row], name));
            }
        }
        if !suppliers.is_empty() {
            self.suppliers.push(suppliers);
        }
        Ok(())
    }
}

/// The suppliers counted, each numbered by its place among them in key
/// order: one bit per supplier key up to the largest, and how many are set
/// before each word of bits.
struct SupplierRanks {
    bits: Vec<u64>,
    rank_before_word: Vec<u32>,
}

impl SupplierRanks {
    /// `suppliers` are keys in ascending order, each once.
    fn new(suppliers: &[u32]) -> Self {
        let largest = suppliers.last().copied().unwrap_or(0);
        let mut bits = vec![0u64; largest as usize / 64 + 1];
        for supplier in suppliers {
            bits[*supplier as usize / 64] |= 1 << (supplier % 64);
        }
        let mut rank = 0;
        let rank_before_word = bits
            .iter()
            .map(|word| {
                let before = rank;
                rank += word.count_ones();
                before
            })
            .collect();
        Self {
            bits,
            rank_before_word,
        }
    }

    /// The rank of `supplier`, if it is one of the suppliers counted.
    #[inline]
    fn find_rank(&self, supplier: u32) -> Option<u32> {
        let word_index = supplier as usize / 64;
        let word = *self.bits.get(word_index)?;
        let bit = supplier % 64;
        (word >> bit & 1 != 0)
            .then(|| self.rank_before_word[word_index] + (word & ((1u64 << bit) - 1)).count_ones())
    }
}

/// What some line items of one order say about who kept it waiting. A line
/// item is late when it arrived after the day it was committed for.
#[derive(Clone, Copy)]
struct OrderSummary {
    first_supplier: u32,
    /// Whether a line item is of another supplier than the first one's.
    has_other_supplier: bool,
    /// How many line items are late.
    late_lines: u32,
    /// The supplier of the first late line item, if any is late.
    late_supplier: u32,
    /// Whether a late line item is of another supplier than the first late
    /// one's.
    has_other_late_supplier: bool,
}

impl OrderSummary {
    #[inline(always)]
    fn start(supplier: u32, is_late: bool) -> Self {
        Self {
            first_supplier: supplier,
            has_other_supplier: false,
            late_lines: u32::from(is_late),
            late_supplier: supplier,
            has_other_late_supplier: false,
        }
    }

    #[inline(always)]
    fn add_line(&mut self, supplier: u32, is_late: bool) {
        self.merge(&Self::start(supplier, is_late));
    }

    /// Adds the summary of more line items of the same order.
    #[inline(always)]
    fn merge(&mut self, more: &Self) {
        self.has_other_supplier |=
            more.has_other_supplier | (more.first_supplier != self.first_supplier);
        let has_late = self.late_lines != 0;
        let more_has_late = more.late_lines != 0;
        self.has_other_late_supplier |= more.has_other_late_supplier
            | (has_late & more_has_late & (more.late_supplier != self.late_supplier));
        self.late_supplier = if has_late {
            self.late_supplier
        } else {
            more.late_supplier
        };
        self.late_lines += more.late_lines;
    }

    /// Whether the order has several suppliers and only one of them is late,
    /// who is then `late_supplier`, with `late_lines` line items.
    #[inline(always)]
    fn is_waiting_for_one(&self) -> bool {
        self.has_other_supplier & (self.late_lines != 0) & !self.has_other_late_supplier
    }
}

/// The first and the last order of a row group. Either may have more line
/// items in a neighbouring row group.
struct RowGroupEnds {
    first_key: i64,
    first: OrderSummary,
    last_key: i64,
    last: OrderSummary,
    /// Whether every line item of the row group is of one order, which
    /// `first` then describes.
    is_one_order: bool,
}

/// An order that waited for one of the suppliers counted, and for no one
/// else.
#[derive(Clone, Copy)]
struct Wait {
    order_key: i64,
    supplier_rank: u32,
    late_lines: u32,
}

/// Finds the orders that only waited for one of the suppliers counted.
struct LineItemConsumer {
    order_key: usize,
    supplier_key: usize,
    commit_date: usize,
    receipt_date: usize,
    supplier_ranks: Arc<SupplierRanks>,
    /// Per row group with any: the waits of the orders that lie inside the
    /// row group, in key order.
    waits: Vec<Vec<Wait>>,
    ends: Vec<RowGroupEnds>,
    /// The orders of the row group being read that wait for one supplier:
    /// the low half of the order's key, the supplier, and the late line
    /// items.
    waiting_orders: Vec<[u32; 3]>,
}

impl RowGroupConsumer for LineItemConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        if rows == 0 {
            return Ok(());
        }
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
        let (lowest_supplier, highest_supplier) =
            row_group.read_integer_bounds(self.supplier_key)?;
        if lowest_supplier < 0 || highest_supplier > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a supplier key does not fit 32 bits".into(),
            ));
        }
        let commit_chunk = row_group.column(self.commit_date)?;
        let receipt_chunk = row_group.column(self.receipt_date)?;
        let commit_dates = commit_chunk.read_i32_dictionary()?;
        let receipt_dates = receipt_chunk.read_i32_dictionary()?;

        let mut key_reader = DeltaReader::new(row_group.column(self.order_key)?)?;
        let mut supplier_reader = DeltaReader::new(row_group.column(self.supplier_key)?)?;
        let mut commit_reader = IndexReader::new(commit_chunk, 16)?;
        let mut receipt_reader = IndexReader::new(receipt_chunk, 16)?;
        let mut keys = [0u32; BATCH_ROWS];
        let mut suppliers = [0u32; BATCH_ROWS];
        let mut commit_indices = [0u16; BATCH_ROWS];
        let mut receipt_indices = [0u16; BATCH_ROWS];
        let mut is_late = [false; BATCH_ROWS];
        // Every order is written here when it ends and kept if it waits for
        // one supplier, so that no branch depends on the data.
        self.waiting_orders.resize(rows + 1, [0; 3]);
        let waiting_orders = &mut self.waiting_orders[..];
        let mut waiting_count = 0;
        let mut first_key = 0;
        let mut first_order: Option<OrderSummary> = None;
        let mut is_in_first_order = true;
        let mut order_key = 0;
        let mut order = OrderSummary::start(0, false);
        let mut descents = 0;
        let mut rows_left = rows;
        while rows_left > 0 {
            let count = rows_left.min(BATCH_ROWS);
            rows_left -= count;
            let keys = &mut keys[..count];
            let suppliers = &mut suppliers[..count];
            let commit_indices = &mut commit_indices[..count];
            let receipt_indices = &mut receipt_indices[..count];
            let is_late = &mut is_late[..count];
            key_reader.read_u32(keys);
            supplier_reader.read_u32(suppliers);
            commit_reader.read(commit_indices);
            receipt_reader.read(receipt_indices);
            let largest_commit = commit_indices.iter().fold(0u16, |a, &b| a.max(b));
            let largest_receipt = receipt_indices.iter().fold(0u16, |a, &b| a.max(b));
            if usize::from(largest_commit) >= commit_dates.len()
                || usize::from(largest_receipt) >= receipt_dates.len()
            {
                return Err(Error::Unsupported(
                    "an index points past its dictionary".into(),
                ));
            }
            for row in 0..count {
                is_late[row] = receipt_dates[usize::from(receipt_indices[row])]
                    > commit_dates[usize::from(commit_indices[row])];
            }

            // The row group's first order is summed up on its own, for the
            // row group before to go on from.
            let mut first_row = 0;
            if first_order.is_none() {
                first_key = keys[0];
                order_key = keys[0];
                order = OrderSummary::start(suppliers[0], is_late[0]);
                first_order = Some(order);
                first_row = 1;
            }
            if is_in_first_order {
                let run = keys.iter().take_while(|key| **key == first_key).count();
                let summary = first_order.as_mut().expect("set with the first row");
                for row in first_row..run {
                    summary.add_line(suppliers[row], is_late[row]);
                }
                is_in_first_order = run == count;
            }
            for row in first_row..count {
                let key = keys[row];
                // A key below the one before it shows as a difference with
                // its top bit set.
                descents |= key.wrapping_sub(order_key) >> 31;
                let is_new = key != order_key;
                waiting_orders[waiting_count] = [order_key, order.late_supplier, order.late_lines];
                waiting_count += usize::from(is_new & order.is_waiting_for_one());
                let started = OrderSummary::start(suppliers[row], is_late[row]);
                let mut continued = order;
                continued.merge(&started);
                order = if is_new { started } else { continued };
                order_key = key;
            }
        }
        if descents != 0 {
            return Err(Error::Unsupported(
                "the line items are not stored in order of their order key".into(),
            ));
        }

        // The first and last orders are settled once the row groups are put
        // in order.
        let mut waits = Vec::new();
        for [key, supplier, late_lines] in &waiting_orders[..waiting_count] {
            if *key == first_key {
                continue;
            }
            if let Some(supplier_rank) = self.supplier_ranks.find_rank(*supplier) {
                waits.push(Wait {
                    order_key: widen_key(*key),
                    supplier_rank,
                    late_lines: *late_lines,
                });
            }
        }
        if !waits.is_empty() {
            self.waits.push(waits);
        }
        self.ends.push(RowGroupEnds {
            first_key: widen_key(first_key),
            first: first_order.expect("the row group has rows"),
            last_key: widen_key(order_key),
            last: order,
            is_one_order: is_in_first_order,
        });
        Ok(())
    }
}

/// Counts, per supplier, the late line items of the waits whose order has
/// the wanted status.
struct OrderConsumer {
    order_key: usize,
    status: usize,
    wanted_status: Arc<str>,
    /// Runs of waits. Order keys ascend inside a run and from one run to
    /// the next.
    waits: Arc<Vec<Vec<Wait>>>,
    /// By supplier rank, shared by every worker.
    late_lines_of_supplier: Arc<Vec<AtomicU64>>,
    keys: Vec<u32>,
    status_indices: Vec<u8>,
}

impl RowGroupConsumer for OrderConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.order_key)?;
        let first_run = self
            .waits
            .partition_point(|run| run[run.len() - 1].order_key < lowest_key);
        if self
            .waits
            .get(first_run)
            .is_none_or(|run| run[0].order_key > highest_key)
        {
            return Ok(());
        }
        // Keys are searched as their distance from the row group's lowest
        // key, kept in 32 bits.
        if !(0..1 << 31).contains(&highest_key.wrapping_sub(lowest_key)) {
            return Err(Error::Unsupported(
                "a row group's order keys span more than 31 bits".into(),
            ));
        }
        self.keys.resize(rows, 0);
        DeltaReader::new(row_group.column(self.order_key)?)?.read_u32(&mut self.keys);
        // Each key must be above the one before it: a difference of zero or
        // with its top bit set is not.
        let mut disorder = 0;
        let mut key_before = self.keys[0].wrapping_sub(1);
        for key in &mut self.keys {
            disorder |= key.wrapping_sub(key_before).wrapping_sub(1) >> 31;
            key_before = *key;
            *key = key.wrapping_sub(lowest_key as u32);
        }
        if disorder != 0 {
            return Err(Error::Unsupported(
                "a row group's orders are not in order of their key, or two share one".into(),
            ));
        }
        let status_chunk = row_group.column(self.status)?;
        let is_wanted_status: Vec<bool> = status_chunk
            .read_byte_array_dictionary()?
            .iter()
            .map(|status| *status == self.wanted_status.as_bytes())
            .collect();
        self.status_indices.resize(rows, 0);
        IndexReader::new(status_chunk, 8)?.read(&mut self.status_indices);

        let mut row = 0;
        for run in &self.waits[first_run..] {
            if run[0].order_key > highest_key {
                break;
            }
            let first_wait = run.partition_point(|wait| wait.order_key < lowest_key);
            for wait in &run[first_wait..] {
                if wait.order_key > highest_key {
                    break;
                }
                let distance = (wait.order_key - lowest_key) as u32;
                row += self.keys[row..].partition_point(|key| *key < distance);
                if row == rows {
                    break;
                }
                if self.keys[row] != distance {
                    continue;
                }
                let is_wanted = *is_wanted_status
                    .get(usize::from(self.status_indices[row]))
                    .ok_or_else(|| {
                        Error::Unsupported("an index points past its dictionary".into())
                    })?;
                if is_wanted {
                    self.late_lines_of_supplier[wait.supplier_rank as usize]
                        .fetch_add(u64::from(wait.late_lines), Ordering::Relaxed);
                }
            }
        }
        Ok(())
    }
}

/// The statement's constants: the status of the orders counted, the name of
/// the suppliers' nation, and how many suppliers to return.
pub fn run(context: &QueryContext<'_>, literals: &Literals) -> Result<RecordBatch, Error> {
    let wanted_status: Arc<str> = Arc::from(literals.read_text(0));
    let wanted_nation: Arc<str> = Arc::from(literals.read_text(1));
    let row_limit = usize::try_from(literals.read_integer(2)?)
        .map_err(|_| Error::Unsupported("the row limit is too large".into()))?;

    let nations = context.load_table("nation")?;
    let nation_key = context.find_column(&nations, "n_nationkey")?;
    let nation_name = context.find_column(&nations, "n_name")?;
    let consumers = scan_row_groups(
        context.dispatcher,
        &nations,
        &[nation_key, nation_name],
        || NationConsumer {
            key: nation_key,
            name: nation_name,
            wanted_name: Arc::clone(&wanted_nation),
            keys: Vec::new(),
        },
    )?;
    let mut nation_keys: Vec<i64> = consumers
        .into_iter()
        .flat_map(|consumer| consumer.keys)
        .collect();
    nation_keys.sort_unstable();
    if nation_keys.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(Error::Unsupported("two nations share a key".into()));
    }
    let nation_keys = Arc::new(nation_keys);

    let suppliers = context.load_table("supplier")?;
    let supplier_key = context.find_column(&suppliers, "s_suppkey")?;
    let supplier_nation = context.find_column(&suppliers, "s_nationkey")?;
    let supplier_name = context.find_column(&suppliers, "s_name")?;
    let consumers = scan_row_groups(
        context.dispatcher,
        &suppliers,
        &[supplier_key, supplier_nation, supplier_name],
        || SupplierConsumer {
            key: supplier_key,
            nation: supplier_nation,
            name: supplier_name,
            nations: Arc::clone(&nation_keys),
            suppliers: Vec::new(),
        },
    )?;
    // Suppliers are ranked by key, which is the order they are stored in.
    let mut supplier_runs: Vec<Vec<(u32, String)>> = consumers
        .into_iter()
        .flat_map(|consumer| consumer.suppliers)
        .collect();
    supplier_runs.sort_unstable_by_key(|run| run[0].0);
    let counted_suppliers: Vec<(u32, String)> = supplier_runs.into_iter().flatten().collect();
    if !counted_suppliers
        .windows(2)
        .all(|pair| pair[0].0 < pair[1].0)
    {
        return Err(Error::Unsupported(
            "the suppliers are not stored in order of their key, or two share one".into(),
        ));
    }
    let supplier_keys: Vec<u32> = counted_suppliers.iter().map(|(key, _)| *key).collect();
    let supplier_ranks = Arc::new(SupplierRanks::new(&supplier_keys));

    let line_items = context.load_table("lineitem")?;
    let order_key = context.find_column(&line_items, "l_orderkey")?;
    let line_supplier = context.find_column(&line_items, "l_suppkey")?;
    let commit_date = context.find_column(&line_items, "l_commitdate")?;
    let receipt_date = context.find_column(&line_items, "l_receiptdate")?;
    let consumers = scan_row_groups(
        context.dispatcher,
        &line_items,
        &[order_key, line_supplier, commit_date, receipt_date],
        || LineItemConsumer {
            order_key,
            supplier_key: line_supplier,
            commit_date,
            receipt_date,
            supplier_ranks: Arc::clone(&supplier_ranks),
            waits: Vec::new(),
            ends: Vec::new(),
            waiting_orders: Vec::new(),
        },
    )?;
    let mut waits = Vec::new();
    let mut ends = Vec::new();
    for consumer in consumers {
        waits.extend(consumer.waits);
        ends.extend(consumer.ends);
    }
    // The table may list its files in any order. Put in order of their
    // keys, an order at the end of a row group goes on at the start of the
    // next one, as long as the keys match; row groups whose keys overlap
    // would not hold each order's line items together.
    ends.sort_unstable_by_key(|ends| (ends.first_key, ends.last_key));
    let mut open: Option<(i64, OrderSummary)> = None;
    let mut close = |order: Option<(i64, OrderSummary)>| {
        let Some((order_key, summary)) = order.filter(|(_, summary)| summary.is_waiting_for_one())
        else {
            return;
        };
        if let Some(supplier_rank) = supplier_ranks.find_rank(summary.late_supplier) {
            waits.push(vec![Wait {
                order_key,
                supplier_rank,
                late_lines: summary.late_lines,
            }]);
        }
    };
    for ends in ends {
        open = match open {
            Some((key, _)) if key > ends.first_key => {
                return Err(Error::Unsupported(
                    "two row groups of line items overlap in their order keys".into(),
                ));
            }
            Some((key, mut summary)) if key == ends.first_key => {
                summary.merge(&ends.first);
                Some((key, summary))
            }
            earlier => {
                close(earlier);
                Some((ends.first_key, ends.first))
            }
        };
        if !ends.is_one_order {
            close(open);
            open = Some((ends.last_key, ends.last));
        }
    }
    close(open);
    waits.sort_unstable_by_key(|run| run[0].order_key);
    let waits = Arc::new(waits);

    let orders = context.load_table("orders")?;
    let orders_key = context.find_column(&orders, "o_orderkey")?;
    let status = context.find_column(&orders, "o_orderstatus")?;
    let late_lines_of_supplier: Arc<Vec<AtomicU64>> = Arc::new(
        (0..counted_suppliers.len())
            .map(|_| AtomicU64::new(0))
            .collect(),
    );
    scan_row_groups(context.dispatcher, &orders, &[orders_key, status], || {
        OrderConsumer {
            order_key: orders_key,
            status,
            wanted_status: Arc::clone(&wanted_status),
            waits: Arc::clone(&waits),
            late_lines_of_supplier: Arc::clone(&late_lines_of_supplier),
            keys: Vec::new(),
            status_indices: Vec::new(),
        }
    })?;
    // Suppliers are grouped by their name.
    let mut count_of_name: HashMap<&str, i64> = HashMap::new();
    for ((_, name), late_lines) in counted_suppliers.iter().zip(late_lines_of_supplier.iter()) {
        let late_lines = late_lines.load(Ordering::Relaxed);
        if late_lines > 0 {
            *count_of_name.entry(name.as_str()).or_default() += late_lines as i64;
        }
    }
    let mut counted: Vec<(&str, i64)> = count_of_name.into_iter().collect();
    let compare_in_result =
        |one: &(&str, i64), other: &(&str, i64)| other.1.cmp(&one.1).then(one.0.cmp(other.0));
    if row_limit < counted.len() {
        if row_limit > 0 {
            counted.select_nth_unstable_by(row_limit - 1, compare_in_result);
        }
        counted.truncate(row_limit);
    }
    counted.sort_unstable_by(compare_in_result);

    ResultValues::build_batch(
        context.result_columns,
        vec![
            ResultValues::Text(counted.iter().map(|(name, _)| name.to_string()).collect()),
            ResultValues::Int64(counted.iter().map(|(_, count)| *count).collect()),
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_order_waits_for_one_supplier_when_only_that_one_is_late() {
        let mut order = OrderSummary::start(7, false);

        order.add_line(9, true);
        order.add_line(9, true);

        assert!(order.is_waiting_for_one());
        assert_eq!((order.late_supplier, order.late_lines), (9, 2));
    }

    #[test]
    fn an_order_with_two_late_suppliers_waits_for_neither() {
        let mut first_part = OrderSummary::start(7, true);
        let later_part = OrderSummary::start(9, true);

        first_part.merge(&later_part);

        assert!(!first_part.is_waiting_for_one());
    }

    #[test]
    fn an_order_of_one_supplier_does_not_wait() {
        let mut order = OrderSummary::start(7, true);

        order.add_line(7, false);

        assert!(!order.is_waiting_for_one());
    }

    #[test]
    fn a_supplier_is_ranked_by_the_suppliers_before_it() {
        let ranks = SupplierRanks::new(&[3, 64, 200]);

        let found = [3, 64, 200, 4, 5000].map(|supplier| ranks.find_rank(supplier));

        assert_eq!(found, [Some(0), Some(1), Some(2), None, None]);
    }
}
