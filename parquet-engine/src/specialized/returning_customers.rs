//! The customers who brought in the most with line items of one return
//! flag, on orders placed in a range of days.
//!
//! A few customers are wanted of tens of millions, and an order's line items
//! cannot bring in more than the order's total price. So the orders are read
//! first, without their line items, and every customer gets the sum of the
//! total prices of its orders in the range: a bound on what it can bring in.
//!
//! Adding to a sum per customer, order by order as they are read, would
//! fetch a cache line from memory for every order, the customers of
//! consecutive orders being far apart. The orders kept are instead set
//! apart by the range of keys their customer's lies in, and the sums made
//! range by range afterwards, each range's in the cache of one core.
//!
//! The line items are read for the orders of those customers only whose
//! bound reaches the least of the best customers found so far. To have such
//! a least from the start, the orders of the customers with the largest
//! bounds are read before all others. An order read lowers its customer's
//! bound from its total price to what it brought in, which mostly takes the
//! customer's other orders out; most row groups of line items are then read
//! for a few orders, up to the last of them, or not at all.
//!
//! Which customers can still reach the least is known only once that least
//! is; the orders are listed before, for the customers whose bound is among
//! the largest of a part of them, and listed again in the unusual case that
//! the least turns out below the bounds listed.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::DataType;

use super::ascending::AscendingKeys;
use super::bits::prefetch_at;
use super::columns::{ByteArrayChunk, DeltaReader, IndexPicker, IndexReader};
use super::huge::HugeWords;
use super::index_set::IndexSet;
use super::result::ResultValues;
use super::scan::{
    IndexConsumer, RowGroupConsumer, RowGroupPages, consume_indices, scan_row_groups,
    scan_some_row_groups,
};
use super::{Error, Literals, QueryContext};

pub const STATEMENT: &str = include_str!("statements/returning_customers.sql");

/// A multiple of the longest run of bit-packed indices a page holds under
/// one header (63 groups of 8), so a column of full runs is unpacked in whole
/// runs.
const BATCH_ROWS: usize = 4 * 504;

/// How many locks the customers' sums are spread over.
const SUM_SHARDS: usize = 1 << 10;

/// How many customer keys one range holds, as a power of two: few enough
/// for their bounds, eight bytes each, to fit the cache of one core beside
/// the orders being added to them.
const CUSTOMERS_PER_RANGE_BITS: u32 = 16;

/// How many words a chunk of kept orders takes: two of header and two an
/// order, in whole cache lines.
const CHUNK_WORDS: usize = 128;

/// How many orders a chunk of kept orders holds.
const CHUNK_ORDERS: usize = CHUNK_WORDS / 2 - 1;

/// How many kept orders a worker gathers before it sets them apart by
/// range. The line an order is set apart to is written to again only many
/// row groups later, when it has long left the processor's cache; gathered,
/// the orders of a range fill whole lines in one go.
const STAGED_ORDERS: usize = 1 << 15;

/// How many orders ahead of the one being set apart its line is asked for.
const ORDERS_AHEAD: usize = 8;

/// How many chunks a worker takes at a time of those no worker has: a huge
/// page of them. Memory is handed out zeroed, a huge page at a time, to the
/// first worker that touches it; workers that touch one page at the same
/// time each zero a page of their own, and all but one are thrown away.
const CHUNKS_PER_TAKE: usize = (2 << 20) / (CHUNK_WORDS * 8);

/// How many chunks ahead of the one being read a range's chunks are asked
/// for.
const CHUNKS_AHEAD: usize = 4;

/// One order in this many, those of the customers with the largest bounds
/// among the first a worker adds up, sets the least bound a worker lists
/// orders for.
const LISTED_ONE_IN: usize = 128;

/// How many customers, those with the largest bounds, have their orders
/// read before all others, for every customer wanted.
const PRIMED_PER_WANTED: usize = 64;

/// How many of the listed customers' bounds are looked at to tell which
/// are the largest.
const PRIMING_SAMPLES: usize = 1 << 14;

/// How many bits of a working sum hold the sum, or the customer's place
/// once it is listed.
const SUM_BITS: u32 = 40;

/// Set in the working sum of a listed customer.
const IS_LISTED: u64 = 1 << SUM_BITS;

/// Set in the bound of a customer whose orders are all read: none of them
/// is to be read again.
const ALL_READ: u64 = 1 << 63;

/// The customers whose orders are listed for their line items to be read,
/// each with its bound: the sum of the total prices of its orders in the
/// range of days, each with an allowance for its rounding. The customer's
/// line items cannot bring in more.
struct ListedCustomers {
    bounds: Vec<AtomicU64>,
    keys: Vec<u32>,
}

impl ListedCustomers {
    #[inline(always)]
    fn read_bound(&self, place: u32) -> u64 {
        self.bounds[place as usize].load(Ordering::Relaxed)
    }

    /// Lowers the bound of the customer at `place` by `by`: what an order
    /// of it was found to fall short of its total price by.
    #[inline(always)]
    fn tighten(&self, place: u32, by: u64) {
        self.bounds[place as usize].fetch_sub(by, Ordering::Relaxed);
    }
}

/// An order placed in the range of days.
#[derive(Clone, Copy)]
struct KeptOrder {
    customer: u32,
    /// The total price, with the allowance for its rounding.
    total: u32,
    /// The key, as its distance from the lowest of the order's row group.
    key_distance: u32,
    /// Which of the row groups its worker read the order is of.
    run: u32,
}

impl KeptOrder {
    fn pack(self) -> [u64; 2] {
        [
            u64::from(self.customer) | u64::from(self.total) << 32,
            u64::from(self.key_distance) | u64::from(self.run) << 32,
        ]
    }

    fn unpack(low: u64, high: u64) -> Self {
        Self {
            customer: low as u32,
            total: (low >> 32) as u32,
            key_distance: high as u32,
            run: (high >> 32) as u32,
        }
    }
}

/// The memory all the workers keep orders in, a chunk at a time. A chunk
/// holds orders one worker kept of one range of customer keys, and names
/// the chunk that worker filled before it for the range.
///
/// It is one mapping, on huge pages, as large as if every order were kept:
/// only what is written takes memory, and workers that each asked for
/// memory as they went would wait for one another to be given every page.
struct OrderChunks {
    /// A chunk's first word is the chunk filled before it, zero for none;
    /// its orders follow from the third word on, two words each.
    words: HugeWords,
    chunk_count: usize,
    /// The first chunk no worker has. Those of the first huge page are
    /// never taken: chunk zero stands for none.
    next_chunk: AtomicUsize,
}

impl OrderChunks {
    /// Room for `order_count` orders kept by `worker_count` workers in
    /// `range_count` ranges.
    fn new(order_count: usize, worker_count: usize, range_count: usize) -> Result<Self, Error> {
        // Every range of every worker may end in a chunk partly filled, and
        // every worker with chunks it took and did not start.
        let chunk_count = order_count.div_ceil(CHUNK_ORDERS)
            + (worker_count + 1) * (range_count + CHUNKS_PER_TAKE);
        if u32::try_from(chunk_count).is_err() {
            return Err(Error::Unsupported(
                "more orders than chunks can be numbered for".into(),
            ));
        }
        Ok(Self {
            words: HugeWords::new(chunk_count * CHUNK_WORDS)?,
            chunk_count,
            next_chunk: AtomicUsize::new(CHUNKS_PER_TAKE),
        })
    }

    /// The first of [`CHUNKS_PER_TAKE`] chunks that are the caller's from
    /// now on.
    fn take_chunks(&self) -> Result<usize, Error> {
        let first = self
            .next_chunk
            .fetch_add(CHUNKS_PER_TAKE, Ordering::Relaxed);
        if first + CHUNKS_PER_TAKE > self.chunk_count {
            return Err(Error::Unsupported(
                "more orders kept than the table was said to hold".into(),
            ));
        }
        Ok(first)
    }

    fn read_previous(&self, chunk: u32) -> u32 {
        self.words.as_slice()[chunk as usize * CHUNK_WORDS].load(Ordering::Relaxed) as u32
    }

    /// The first `len` orders of `chunk`.
    fn iter_orders(&self, chunk: u32, len: u8) -> impl Iterator<Item = KeptOrder> + '_ {
        let first = chunk as usize * CHUNK_WORDS + 2;
        self.words.as_slice()[first..first + usize::from(len) * 2]
            .chunks_exact(2)
            .map(|words| {
                KeptOrder::unpack(
                    words[0].load(Ordering::Relaxed),
                    words[1].load(Ordering::Relaxed),
                )
            })
    }

    fn prefetch_header(&self, chunk: u32) {
        prefetch_at(self.words.as_slice(), chunk as usize * CHUNK_WORDS);
    }

    fn prefetch(&self, chunk: u32) {
        for line in 0..CHUNK_WORDS / 8 {
            prefetch_at(
                self.words.as_slice(),
                chunk as usize * CHUNK_WORDS + line * 8,
            );
        }
    }
}

/// The orders one worker kept, set apart by the range of keys their
/// customer's lies in.
struct OrdersByRange {
    chunks: Arc<OrderChunks>,
    /// Per range, the chunk being filled; zero for a range with no orders.
    last_chunks: Vec<u32>,
    /// Per range, how many orders the chunk being filled holds.
    last_lens: Vec<u8>,
    /// The next of the chunks taken and not started, and where they end.
    next_taken: usize,
    taken_end: usize,
}

impl OrdersByRange {
    fn new(chunks: Arc<OrderChunks>, range_count: usize) -> Self {
        Self {
            chunks,
            last_chunks: vec![0; range_count],
            last_lens: vec![0; range_count],
            next_taken: 0,
            taken_end: 0,
        }
    }

    /// Where the next order of `range` goes, in words; where its header
    /// lies for a range with no orders yet.
    #[inline(always)]
    fn find_next_place(&self, range: usize) -> usize {
        self.last_chunks[range] as usize * CHUNK_WORDS + 2 + usize::from(self.last_lens[range]) * 2
    }

    /// Sets the orders of `staged` apart, each two words of
    /// [`KeptOrder::pack`].
    fn set_apart(&mut self, staged: &[u64]) -> Result<(), Error> {
        let words = self.chunks.words.as_slice();
        for (order, packed) in staged.chunks_exact(2).enumerate() {
            if let Some(ahead) = staged.get((order + ORDERS_AHEAD) * 2) {
                let range_ahead = (*ahead as u32 >> CUSTOMERS_PER_RANGE_BITS) as usize;
                prefetch_at(words, self.find_next_place(range_ahead));
            }
            let range = (packed[0] as u32 >> CUSTOMERS_PER_RANGE_BITS) as usize;
            let mut len = usize::from(self.last_lens[range]);
            if self.last_chunks[range] == 0 || len == CHUNK_ORDERS {
                if self.next_taken == self.taken_end {
                    self.next_taken = self.chunks.take_chunks()?;
                    self.taken_end = self.next_taken + CHUNKS_PER_TAKE;
                }
                self.chunks.words.zero_line(self.next_taken * CHUNK_WORDS);
                words[self.next_taken * CHUNK_WORDS]
                    .store(u64::from(self.last_chunks[range]), Ordering::Relaxed);
                self.last_chunks[range] = self.next_taken as u32;
                self.next_taken += 1;
                len = 0;
            }
            let place = self.last_chunks[range] as usize * CHUNK_WORDS + 2 + len * 2;
            if place % 8 == 0 {
                // The order starts a cache line, which is all written
                // before any of it is read.
                self.chunks.words.zero_line(place);
            }
            words[place].store(packed[0], Ordering::Relaxed);
            words[place + 1].store(packed[1], Ordering::Relaxed);
            self.last_lens[range] = (len + 1) as u8;
        }
        Ok(())
    }
}

/// The orders kept, by all the workers that read orders.
struct KeptOrders {
    chunks: Arc<OrderChunks>,
    by_worker: Vec<OrdersByRange>,
}

impl KeptOrders {
    /// Replaces `listed` with the chunks the workers filled for `range`:
    /// each chunk, how many orders it holds, and its worker.
    fn list_range_chunks(&self, range: usize, listed: &mut Vec<(u32, u8, usize)>) {
        listed.clear();
        for (worker, orders) in self.by_worker.iter().enumerate() {
            if orders.last_chunks[range] != 0 {
                self.chunks.prefetch_header(orders.last_chunks[range]);
                listed.push((orders.last_chunks[range], orders.last_lens[range], worker));
            }
        }
        // A chunk names the one before it, so the chunks are found a step
        // back at a time, every worker's at once: a step's chunks are asked
        // for together and are there by the time they are read.
        let mut step_start = 0;
        while step_start < listed.len() {
            let step_end = listed.len();
            for place in step_start..step_end {
                let (chunk, _, worker) = listed[place];
                let previous = self.chunks.read_previous(chunk);
                if previous != 0 {
                    self.chunks.prefetch_header(previous);
                    listed.push((previous, CHUNK_ORDERS as u8, worker));
                }
            }
            step_start = step_end;
        }
    }
}

/// Keeps the orders placed in the range of days.
struct OrderConsumer {
    order_key: usize,
    customer_key: usize,
    date: usize,
    total_price: usize,
    /// The first day of the range and the day after its last, in days since
    /// 1970-01-01.
    first_date: i32,
    end_date: i32,
    /// What an order's total price is taken to fall short of its line
    /// items by at most: a total is rounded to its scale, line item by line
    /// item, and what the line items bring in is not. One whole unit, in
    /// the total's smallest units.
    rounding_allowance: u32,
    kept: OrdersByRange,
    /// Orders kept and not set apart yet, two words each.
    staged: Vec<u64>,
    /// What setting the last orders apart failed with, if it did.
    failure: Option<Error>,
    /// The lowest and the highest key of every row group with kept orders,
    /// in the order the row groups were read.
    run_key_ranges: Vec<(i64, i64)>,
    /// Bit `row % 16` of mask `row / 16` is set for an order placed in the
    /// range of days.
    in_range_masks: Vec<u16>,
    rows_in_range: Vec<usize>,
    /// The customer, the total price and the low 32 bits of the key of
    /// each order in range of the row group being read.
    customers: Vec<u32>,
    totals: Vec<u32>,
    keys: Vec<u32>,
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
                self.rows_in_range[in_range_count] = word * 64 + in_range.trailing_zeros() as usize;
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
        let (lowest_total, highest_total) = row_group.read_integer_bounds(self.total_price)?;
        if lowest_total < 0
            || highest_total >= i64::from(u32::MAX) - i64::from(self.rounding_allowance)
        {
            return Err(Error::Unsupported(
                "a total price is negative or does not fit 32 bits".into(),
            ));
        }
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.order_key)?;
        if !(0..1 << 31).contains(&highest_key.wrapping_sub(lowest_key)) {
            return Err(Error::Unsupported(
                "a row group's order keys span more than 31 bits".into(),
            ));
        }
        // The three columns are read at the orders in range only. A key is
        // read to its low 32 bits, which tell its distance from the lowest.
        self.customers.clear();
        DeltaReader::new(row_group.column(self.customer_key)?)?
            .read_u32_rows(rows_in_range, &mut self.customers);
        self.totals.clear();
        DeltaReader::new(row_group.column(self.total_price)?)?
            .read_u32_rows(rows_in_range, &mut self.totals);
        self.keys.clear();
        DeltaReader::new(row_group.column(self.order_key)?)?
            .read_u32_rows(rows_in_range, &mut self.keys);
        let run = self.run_key_ranges.len() as u32;
        let mut previous_key = None;
        for ((customer, total), key) in self.customers.iter().zip(&self.totals).zip(&self.keys) {
            let range = (customer >> CUSTOMERS_PER_RANGE_BITS) as usize;
            if range >= self.kept.last_chunks.len() {
                return Err(Error::Unsupported(
                    "an order of a customer past the largest".into(),
                ));
            }
            // An order is kept once, so the keys kept must each be above
            // the one before.
            let key_distance = key.wrapping_sub(lowest_key as u32);
            if previous_key.is_some_and(|previous| previous >= key_distance) {
                return Err(Error::Unsupported("two orders share a key".into()));
            }
            previous_key = Some(key_distance);
            if self.staged.len() == 2 * STAGED_ORDERS {
                self.kept.set_apart(&self.staged)?;
                self.staged.clear();
            }
            self.staged.extend_from_slice(
                &KeptOrder {
                    customer: *customer,
                    total: total + self.rounding_allowance,
                    key_distance,
                    run,
                }
                .pack(),
            );
        }
        self.run_key_ranges.push((lowest_key, highest_key));
        Ok(())
    }

    fn finish(&mut self) {
        self.failure = self.kept.set_apart(&self.staged).err();
        self.staged = Vec::new();
    }
}

/// Adds up, range by range, the total prices of each customer's kept
/// orders, and lists the orders of the customers with the largest sums.
struct BoundConsumer {
    kept: Arc<KeptOrders>,
    /// Per worker that read orders, the lowest key of each of its row
    /// groups with kept orders.
    run_lowest_keys: Arc<Vec<Vec<i64>>>,
    /// Per customer key of a range, the sum being made. A sum is that of
    /// the range being added up if its high bits name the range; its low
    /// [`SUM_BITS`] are the sum, or the customer's place among those
    /// listed once [`IS_LISTED`] is set. The sums are the worker's own, and
    /// the same for every range, so they stay in its core's cache.
    range_sums: Vec<u64>,
    /// The chunks of the range being added up.
    range_chunks: Vec<(u32, u8, usize)>,
    /// The least bound a customer's orders are listed for. Without one,
    /// it is set from the first range added up, to the bound one order in
    /// [`LISTED_ONE_IN`] has or exceeds.
    least_listed: Option<u64>,
    sampled_bounds: Vec<u64>,
    /// The customers listed, each with its bound, and their orders, which
    /// name their customer by its place among these.
    customers: Vec<(u64, u32)>,
    orders: Vec<OrderToRead>,
}

impl IndexConsumer for BoundConsumer {
    fn consume(&mut self, range: usize) -> Result<(), Error> {
        let kept = Arc::clone(&self.kept);
        let chunks = &kept.chunks;
        kept.list_range_chunks(range, &mut self.range_chunks);
        if self.range_sums.is_empty() {
            // Any sum that names no range, and not zero: memory asked for
            // zeroed is only lent until it is written to, and each page of
            // it then given a second time. Made here, by the worker that
            // adds to them.
            self.range_sums = vec![1; 1 << CUSTOMERS_PER_RANGE_BITS];
        }
        let range_tag = (range as u64 + 1) << (SUM_BITS + 1);
        let key_mask = (1usize << CUSTOMERS_PER_RANGE_BITS) - 1;
        let sum_mask = IS_LISTED - 1;
        let mut any_sum = 0;
        for (place, (chunk, len, _)) in self.range_chunks.iter().enumerate() {
            if let Some((chunk_ahead, _, _)) = self.range_chunks.get(place + CHUNKS_AHEAD) {
                chunks.prefetch(*chunk_ahead);
            }
            for order in chunks.iter_orders(*chunk, *len) {
                let sum = &mut self.range_sums[order.customer as usize & key_mask];
                let sum_so_far = if *sum & !(IS_LISTED | sum_mask) == range_tag {
                    *sum
                } else {
                    range_tag
                };
                *sum = sum_so_far + u64::from(order.total);
                any_sum |= *sum;
            }
        }
        // A sum past its bits carries into the bit above them, which no
        // sum has otherwise set yet.
        if any_sum & IS_LISTED != 0 {
            return Err(Error::Unsupported(
                "a customer's total prices add up past 40 bits".into(),
            ));
        }
        let least_listed = match self.least_listed {
            Some(least_listed) => least_listed,
            None => {
                self.sampled_bounds.clear();
                for (chunk, len, _) in &self.range_chunks {
                    for order in chunks.iter_orders(*chunk, *len) {
                        self.sampled_bounds
                            .push(self.range_sums[order.customer as usize & key_mask] & sum_mask);
                    }
                }
                let listed_count = self.sampled_bounds.len() / LISTED_ONE_IN;
                let least_listed = match listed_count.checked_sub(1) {
                    Some(last_listed) => {
                        *self
                            .sampled_bounds
                            .select_nth_unstable_by_key(last_listed, |bound| Reverse(*bound))
                            .1
                    }
                    // Too few orders to tell which are the largest.
                    None => 0,
                };
                self.least_listed = Some(least_listed);
                least_listed
            }
        };
        for (chunk, len, worker) in &self.range_chunks {
            for order in chunks.iter_orders(*chunk, *len) {
                let sum = &mut self.range_sums[order.customer as usize & key_mask];
                let place = if *sum & IS_LISTED != 0 {
                    (*sum & sum_mask) as u32
                } else if *sum & sum_mask >= least_listed {
                    let place = self.customers.len() as u32;
                    self.customers.push((*sum & sum_mask, order.customer));
                    *sum = range_tag | IS_LISTED | u64::from(place);
                    place
                } else {
                    continue;
                };
                self.orders.push(OrderToRead {
                    key: self.run_lowest_keys[*worker][order.run as usize]
                        + i64::from(order.key_distance),
                    total: order.total,
                    place,
                });
            }
        }
        Ok(())
    }
}

/// An order whose line items are to be read.
#[derive(Clone, Copy, Default)]
struct OrderToRead {
    key: i64,
    /// The total price, with the allowance for its rounding.
    total: u32,
    /// The place of its customer among the customers listed.
    place: u32,
}

/// Orders whose line items are to be read, laid out so that those with keys
/// in a range are found without looking at the others: the span of the keys
/// is cut in slices of equal width, and the orders lie slice after slice.
struct OrdersToRead {
    lowest_key: i64,
    /// How many keys the span holds.
    key_span: u64,
    /// A key's slice is its distance from the lowest, shifted by this.
    slice_shift: u32,
    /// Where each slice's orders start in `orders`, and where the last
    /// slice's end.
    slice_starts: Vec<u32>,
    orders: Vec<OrderToRead>,
}

impl OrdersToRead {
    /// The orders of `parts`. An order of a part names its customer by its
    /// place counted from the part's of `first_places`.
    fn new(parts: &[Vec<OrderToRead>], first_places: &[u32]) -> Self {
        let keys = || parts.iter().flatten().map(|order| order.key);
        let lowest_key = keys().min().unwrap_or(0);
        let highest_key = keys().max().unwrap_or(0);
        let order_count: usize = parts.iter().map(Vec::len).sum();
        let key_span = (highest_key - lowest_key) as u64 + 1;
        // About as many slices as orders, and no more than two bytes
        // number: the orders are put in their slices a byte of the slice's
        // number at a time, the low byte first, so that they are written
        // to few places at once.
        let slice_bits = (usize::BITS - order_count.leading_zeros()).min(16);
        let slice_shift = (u64::BITS - key_span.leading_zeros()).saturating_sub(slice_bits);
        let find_slice = |key: i64| (((key - lowest_key) as u64) >> slice_shift) as usize;
        let slice_count = find_slice(highest_key) + 1;
        let mut slice_starts = vec![0u32; slice_count + 1];
        let mut low_byte_places = [0usize; 257];
        let mut high_byte_places = [0usize; 257];
        for key in keys() {
            let slice = find_slice(key);
            slice_starts[slice + 1] += 1;
            low_byte_places[(slice & 255) + 1] += 1;
            high_byte_places[(slice >> 8) + 1] += 1;
        }
        for slice in 0..slice_count {
            slice_starts[slice + 1] += slice_starts[slice];
        }
        for byte in 0..256 {
            low_byte_places[byte + 1] += low_byte_places[byte];
            high_byte_places[byte + 1] += high_byte_places[byte];
        }
        let mut by_low_byte = vec![OrderToRead::default(); order_count];
        for (part, first_place) in parts.iter().zip(first_places) {
            for order in part {
                let place = &mut low_byte_places[find_slice(order.key) & 255];
                by_low_byte[*place] = OrderToRead {
                    place: order.place + first_place,
                    ..*order
                };
                *place += 1;
            }
        }
        let mut orders = vec![OrderToRead::default(); order_count];
        for order in by_low_byte {
            let place = &mut high_byte_places[find_slice(order.key) >> 8];
            orders[*place] = order;
            *place += 1;
        }
        Self {
            lowest_key,
            key_span,
            slice_shift,
            slice_starts,
            orders,
        }
    }

    /// Replaces `found` with the orders with keys in `lowest..=highest`, in
    /// key order.
    fn find_in_range(&self, lowest: i64, highest: i64, found: &mut Vec<OrderToRead>) {
        found.clear();
        let highest_key = self.lowest_key + (self.key_span - 1) as i64;
        if self.orders.is_empty() || highest < self.lowest_key || lowest > highest_key {
            return;
        }
        let first_slice =
            ((lowest.max(self.lowest_key) - self.lowest_key) as u64 >> self.slice_shift) as usize;
        let last_slice =
            ((highest.min(highest_key) - self.lowest_key) as u64 >> self.slice_shift) as usize;
        let orders = &self.orders
            [self.slice_starts[first_slice] as usize..self.slice_starts[last_slice + 1] as usize];
        found.extend(
            orders
                .iter()
                .filter(|order| (lowest..=highest).contains(&order.key)),
        );
        found.sort_unstable_by_key(|order| order.key);
    }
}

/// What each customer brought in with the line items read so far, and the
/// customers who brought in the most.
struct BestCustomers {
    wanted: usize,
    /// By customer key, spread over locks by the key's low bits.
    sums: Vec<Mutex<HashMap<u32, u64>>>,
    /// The `wanted` largest sums, at most, each with its customer.
    best: Mutex<Vec<(u64, u32)>>,
    /// The least of the best once there are `wanted` of them, zero before:
    /// what a customer has to bring in to displace one.
    least: AtomicU64,
}

impl BestCustomers {
    fn new(wanted: usize) -> Self {
        Self {
            wanted,
            sums: (0..SUM_SHARDS)
                .map(|_| Mutex::new(HashMap::new()))
                .collect(),
            best: Mutex::new(Vec::with_capacity(wanted)),
            least: AtomicU64::new(0),
        }
    }

    /// Adds what an order of `customer` brought in.
    fn add(&self, customer: u32, revenue: u64) {
        let sum = {
            let mut sums = self.sums[customer as usize % SUM_SHARDS]
                .lock()
                .expect("no holder of the lock panics");
            let sum = sums.entry(customer).or_insert(0);
            *sum += revenue;
            *sum
        };
        if sum <= self.least.load(Ordering::Relaxed) || self.wanted == 0 {
            return;
        }
        let mut best = self.best.lock().expect("no holder of the lock panics");
        if let Some(entry) = best.iter_mut().find(|(_, of)| *of == customer) {
            // Another order of the customer may have got here first with a
            // later sum.
            entry.0 = entry.0.max(sum);
        } else if best.len() < self.wanted {
            best.push((sum, customer));
        } else {
            let least = best.iter_mut().min().expect("there are best customers");
            if sum > least.0 {
                *least = (sum, customer);
            }
        }
        if best.len() == self.wanted {
            let least = best.iter().min().expect("there are best customers").0;
            self.least.store(least, Ordering::Relaxed);
        }
    }
}

/// Adds up what orders bring in with their line items of the wanted flag.
struct LineItemConsumer {
    order_key: usize,
    price: usize,
    discount: usize,
    flag: usize,
    /// One, in the discount's smallest units.
    whole_share: i64,
    wanted_flag: Arc<str>,
    orders: Arc<OrdersToRead>,
    /// Whether every one of the orders is read, whatever its customer's
    /// bound: so are the orders read before all others, which set the least
    /// the bounds are held against.
    reads_every_order: bool,
    customers: Arc<ListedCustomers>,
    best: Arc<BestCustomers>,
    /// The orders with keys in the row group's range, and of them those
    /// whose line items are read.
    in_range: Vec<OrderToRead>,
    candidates: Vec<OrderToRead>,
    /// Of each candidate with line items here: which candidate, its first
    /// row and its row count.
    order_lines: Vec<(usize, usize, usize)>,
    /// The rows with the wanted flag of the candidates' line items, and per
    /// entry of `order_lines` how many of them there are up to its last.
    wanted_rows: Vec<usize>,
    wanted_ends: Vec<usize>,
    prices: Vec<u32>,
    /// What each row of `wanted_rows` brings in.
    line_revenues: Vec<u64>,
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
        self.orders
            .find_in_range(lowest_key, highest_key, &mut self.in_range);
        // A customer's bound is in a price's units, what it brings in is in
        // a price's times a discount's.
        let bound_factor = self.whole_share as u64;
        let least = self.best.least.load(Ordering::Relaxed);
        self.candidates.clear();
        for order in &self.in_range {
            let bound = self.customers.read_bound(order.place);
            if self.reads_every_order || (bound & ALL_READ == 0 && bound * bound_factor >= least) {
                self.candidates.push(*order);
            }
        }
        if self.candidates.is_empty() {
            return Ok(());
        }

        let mut keys = AscendingKeys::new(row_group.column(self.order_key)?, lowest_key)?;
        self.order_lines.clear();
        for (candidate, order) in self.candidates.iter().enumerate() {
            let (first_row, line_count) = keys.seek((order.key - lowest_key) as u32)?;
            if line_count > 0 {
                self.order_lines.push((candidate, first_row, line_count));
            }
        }
        let Some((_, last_first_row, last_line_count)) = self.order_lines.last() else {
            return Ok(());
        };
        // The flags are read before the prices: line items of another flag
        // need no price, and the columns are read up to the last row
        // needed only.
        let flag_chunk = row_group.column(self.flag)?;
        let is_wanted_flag: Vec<bool> = flag_chunk
            .read_byte_array_dictionary()?
            .iter()
            .map(|flag| *flag == self.wanted_flag.as_bytes())
            .collect();
        let mut flags =
            IndexPicker::new_placing_through(flag_chunk, last_first_row + last_line_count - 1)?;
        self.wanted_rows.clear();
        self.wanted_ends.clear();
        for (_, first_row, line_count) in &self.order_lines {
            for row in *first_row..first_row + line_count {
                let is_wanted = is_wanted_flag
                    .get(flags.pick(row) as usize)
                    .ok_or_else(|| {
                        Error::Unsupported("an index points past its dictionary".into())
                    })?;
                if *is_wanted {
                    self.wanted_rows.push(row);
                }
            }
            self.wanted_ends.push(self.wanted_rows.len());
        }
        self.prices.clear();
        self.line_revenues.clear();
        let mut kept_shares = Vec::new();
        if let Some(last_wanted_row) = self.wanted_rows.last() {
            let (lowest_price, highest_price) = row_group.read_integer_bounds(self.price)?;
            if lowest_price < 0 || highest_price > i64::from(u32::MAX) {
                return Err(Error::Unsupported(
                    "a price is negative or does not fit 32 bits".into(),
                ));
            }
            DeltaReader::new(row_group.column(self.price)?)?
                .read_u32_rows(&self.wanted_rows, &mut self.prices);
            let discount_chunk = row_group.column(self.discount)?;
            for discount in discount_chunk.read_i64_dictionary()? {
                if !(0..=self.whole_share).contains(&discount) {
                    return Err(Error::Unsupported(
                        "a discount below zero or above one".into(),
                    ));
                }
                kept_shares.push((self.whole_share - discount) as u64);
            }
            let mut discounts = IndexPicker::new_placing_through(discount_chunk, *last_wanted_row)?;
            for (row, price) in self.wanted_rows.iter().zip(&self.prices) {
                let kept_share =
                    kept_shares
                        .get(discounts.pick(*row) as usize)
                        .ok_or_else(|| {
                            Error::Unsupported("an index points past its dictionary".into())
                        })?;
                self.line_revenues.push(u64::from(*price) * kept_share);
            }
        }
        let mut first_wanted = 0;
        for ((candidate, _, _), wanted_end) in self.order_lines.iter().zip(&self.wanted_ends) {
            let order = self.candidates[*candidate];
            let revenue: u64 = self.line_revenues[first_wanted..*wanted_end].iter().sum();
            first_wanted = *wanted_end;
            if revenue > u64::from(order.total) * bound_factor {
                return Err(Error::Unsupported(
                    "an order's line items bring in more than its total price".into(),
                ));
            }
            // The order's customer can bring in that much less than was
            // taken. An order at either end of the row group's keys may
            // have more line items in the row group next to it.
            if !self.reads_every_order && lowest_key < order.key && order.key < highest_key {
                self.customers.tighten(
                    order.place,
                    u64::from(order.total) - revenue.div_ceil(bound_factor),
                );
            }
            if revenue > 0 {
                self.best
                    .add(self.customers.keys[order.place as usize], revenue);
            }
        }
        Ok(())
    }
}

/// Reads the key and name of every nation.
struct NationConsumer {
    key: usize,
    name: usize,
    nations: Vec<(i64, String)>,
}

impl RowGroupConsumer for NationConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let mut keys = vec![0i64; row_group.row_count()];
        DeltaReader::new(row_group.column(self.key)?)?.read(&mut keys);
        let names = ByteArrayChunk::read(row_group.column(self.name)?)?;
        for (row, key) in keys.into_iter().enumerate() {
            let name = String::from_utf8_lossy(names.read_value(row)).into_owned();
            self.nations.push((key, name));
        }
        Ok(())
    }
}

/// What the result tells of a customer.
struct FoundCustomer {
    key: u32,
    name: String,
    address: String,
    nation_key: i64,
    phone: String,
    account_balance: i64,
    comment: String,
}

/// Reads the customers whose keys it was given.
struct CustomerConsumer {
    key: usize,
    name: usize,
    address: usize,
    nation: usize,
    phone: usize,
    account_balance: usize,
    comment: usize,
    /// The keys of the customers to read, ascending.
    wanted: Arc<Vec<u32>>,
    found: Vec<FoundCustomer>,
}

impl RowGroupConsumer for CustomerConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let rows = row_group.row_count();
        let mut keys = vec![0u32; rows];
        DeltaReader::new(row_group.column(self.key)?)?.read_u32(&mut keys);
        let wanted_rows: Vec<usize> = (0..rows)
            .filter(|row| self.wanted.binary_search(&keys[*row]).is_ok())
            .collect();
        if wanted_rows.is_empty() {
            return Ok(());
        }
        let names = ByteArrayChunk::read_rows(row_group.column(self.name)?, &wanted_rows)?;
        let addresses = ByteArrayChunk::read_rows(row_group.column(self.address)?, &wanted_rows)?;
        let phones = ByteArrayChunk::read_rows(row_group.column(self.phone)?, &wanted_rows)?;
        let comments = ByteArrayChunk::read_rows(row_group.column(self.comment)?, &wanted_rows)?;
        let mut account_balances = Vec::with_capacity(wanted_rows.len());
        DeltaReader::new(row_group.column(self.account_balance)?)?
            .read_rows(&wanted_rows, &mut account_balances);
        let nation_chunk = row_group.column(self.nation)?;
        let nations = nation_chunk.read_i64_dictionary()?;
        let mut nation_indices = vec![0u8; rows];
        IndexReader::new(nation_chunk, 8)?.read(&mut nation_indices);
        for (found, row) in wanted_rows.into_iter().enumerate() {
            let nation_key = *nations
                .get(usize::from(nation_indices[row]))
                .ok_or_else(|| Error::Unsupported("an index points past its dictionary".into()))?;
            self.found.push(FoundCustomer {
                key: keys[row],
                name: String::from_utf8_lossy(&names[found]).into_owned(),
                address: String::from_utf8_lossy(&addresses[found]).into_owned(),
                nation_key,
                phone: String::from_utf8_lossy(&phones[found]).into_owned(),
                account_balance: account_balances[found],
                comment: String::from_utf8_lossy(&comments[found]).into_owned(),
            });
        }
        Ok(())
    }
}

/// The statement's constants: the one a discount is taken from, the first
/// day of the range and the day after its last, the return flag, and how
/// many customers are wanted.
pub fn run(context: &QueryContext<'_>, literals: &Literals) -> Result<RecordBatch, Error> {
    literals.expect(0, "1")?;
    let first_date = literals.read_date(1)?;
    let end_date = literals.read_date(2)?;
    let wanted_flag: Arc<str> = Arc::from(literals.read_text(3));
    let wanted = usize::try_from(literals.read_integer(4)?)
        .map_err(|_| Error::Unsupported("a negative number of customers wanted".into()))?;

    let customers = context.load_table("customer")?;
    let customer_key = context.find_column(&customers, "c_custkey")?;
    let mut customer_row_groups = Vec::with_capacity(customers.row_groups().len());
    let mut largest_customer = 0;
    for (index, row_group) in customers.row_groups().iter().enumerate() {
        let (lowest, highest) = RowGroupPages::read_bounds_of(row_group, customer_key)?;
        if lowest < 0 || highest > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a customer key does not fit 32 bits".into(),
            ));
        }
        largest_customer = largest_customer.max(highest);
        customer_row_groups.push((lowest, highest, index));
    }
    let range_count = (largest_customer as usize >> CUSTOMERS_PER_RANGE_BITS) + 1;

    let read_nations = || {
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
                nations: Vec::new(),
            },
        )?;
        let nations: Vec<(i64, String)> = consumers
            .into_iter()
            .flat_map(|consumer| consumer.nations)
            .collect();
        Ok::<_, Error>(nations)
    };
    // The line items' row groups, each with the lowest and the highest of
    // its order keys, in key order.
    let list_line_items = || {
        let line_items = context.load_table("lineitem")?;
        let line_order_key = context.find_column(&line_items, "l_orderkey")?;
        let mut key_ranges = Vec::with_capacity(line_items.row_groups().len());
        for (index, row_group) in line_items.row_groups().iter().enumerate() {
            let (lowest, highest) = RowGroupPages::read_bounds_of(row_group, line_order_key)?;
            key_ranges.push((lowest, highest, index));
        }
        key_ranges.sort_unstable();
        if !key_ranges.windows(2).all(|pair| pair[0].1 <= pair[1].0) {
            return Err(Error::Unsupported(
                "two row groups of line items overlap in their keys".into(),
            ));
        }
        Ok::<_, Error>((line_items, key_ranges))
    };
    // The line items' row groups are listed, and the nations read, while
    // the orders are read.
    let (line_items, nations, orders_read) = std::thread::scope(|scope| {
        let line_items = scope.spawn(list_line_items);
        let nations = scope.spawn(read_nations);
        let read_orders = || {
            let orders = context.load_table("orders")?;
            let order_key = context.find_column(&orders, "o_orderkey")?;
            let order_customer = context.find_column(&orders, "o_custkey")?;
            let order_date = context.find_column(&orders, "o_orderdate")?;
            let total_price = context.find_column(&orders, "o_totalprice")?;
            let total_scale = context.find_scale(&orders, total_price)?;
            let order_count: i64 = orders
                .row_groups()
                .iter()
                .map(|row_group| row_group.num_rows)
                .sum();
            let chunks = Arc::new(OrderChunks::new(
                order_count as usize,
                context.dispatcher.worker_count(),
                range_count,
            )?);
            let consumers = scan_row_groups(
                context.dispatcher,
                &orders,
                &[order_key, order_customer, order_date, total_price],
                || OrderConsumer {
                    order_key,
                    customer_key: order_customer,
                    date: order_date,
                    total_price,
                    first_date,
                    end_date,
                    rounding_allowance: 10u32.pow(total_scale),
                    kept: OrdersByRange::new(Arc::clone(&chunks), range_count),
                    staged: Vec::with_capacity(2 * STAGED_ORDERS),
                    failure: None,
                    run_key_ranges: Vec::new(),
                    in_range_masks: Vec::new(),
                    rows_in_range: Vec::new(),
                    customers: Vec::new(),
                    totals: Vec::new(),
                    keys: Vec::new(),
                },
            )?;
            Ok::<_, Error>((consumers, chunks, total_scale))
        };
        let orders_read = read_orders();
        let nations = nations
            .join()
            .expect("a failed scan is an error, not a panic");
        let line_items = line_items
            .join()
            .expect("listing row groups does not panic");
        (line_items, nations, orders_read)
    });
    let (order_consumers, chunks, total_scale) = orders_read?;
    let nations = nations?;
    let (line_items, line_key_ranges) = line_items?;

    let mut order_key_ranges: Vec<(i64, i64)> = order_consumers
        .iter()
        .flat_map(|consumer| consumer.run_key_ranges.iter().copied())
        .collect();
    order_key_ranges.sort_unstable();
    if order_key_ranges
        .windows(2)
        .any(|pair| pair[0].1 >= pair[1].0)
    {
        return Err(Error::Unsupported(
            "two row groups of orders overlap in their keys".into(),
        ));
    }
    let mut kept = KeptOrders {
        chunks,
        by_worker: Vec::with_capacity(order_consumers.len()),
    };
    let mut run_lowest_keys = Vec::with_capacity(order_consumers.len());
    for consumer in order_consumers {
        if let Some(failure) = consumer.failure {
            return Err(failure);
        }
        kept.by_worker.push(consumer.kept);
        run_lowest_keys.push(
            consumer
                .run_key_ranges
                .into_iter()
                .map(|(lowest, _)| lowest)
                .collect::<Vec<i64>>(),
        );
    }
    let kept = Arc::new(kept);
    let run_lowest_keys = Arc::new(run_lowest_keys);

    let line_order_key = context.find_column(&line_items, "l_orderkey")?;
    let price = context.find_column(&line_items, "l_extendedprice")?;
    let discount = context.find_column(&line_items, "l_discount")?;
    let flag = context.find_column(&line_items, "l_returnflag")?;
    let price_scale = context.find_scale(&line_items, price)?;
    let discount_scale = context.find_scale(&line_items, discount)?;
    if price_scale != total_scale {
        return Err(Error::Unsupported(
            "prices and total prices of different scales".into(),
        ));
    }
    match context.result_columns.get(2) {
        Some((_, DataType::Decimal128(_, scale) | DataType::Decimal64(_, scale)))
            if i64::from(*scale) == i64::from(price_scale + discount_scale) => {}
        _ => {
            return Err(Error::Unsupported(
                "the revenue is not returned at the scale it is summed at".into(),
            ));
        }
    }
    let whole_share = 10i64.pow(discount_scale);
    let line_columns = [line_order_key, price, discount, flag];
    let create_line_consumer = |orders: &Arc<OrdersToRead>,
                                reads_every_order: bool,
                                customers: &Arc<ListedCustomers>,
                                best: &Arc<BestCustomers>| {
        LineItemConsumer {
            order_key: line_order_key,
            price,
            discount,
            flag,
            whole_share,
            wanted_flag: Arc::clone(&wanted_flag),
            orders: Arc::clone(orders),
            reads_every_order,
            customers: Arc::clone(customers),
            best: Arc::clone(best),
            in_range: Vec::new(),
            candidates: Vec::new(),
            order_lines: Vec::new(),
            wanted_rows: Vec::new(),
            wanted_ends: Vec::new(),
            prices: Vec::new(),
            line_revenues: Vec::new(),
        }
    };

    // The orders are listed for the customers with the largest bounds, and
    // listed again in the unusual case that the least of the best customers
    // these bring turns out below the bounds listed.
    let mut least_to_list = None;
    let (listed_customers, to_read, best) = loop {
        let bound_consumers = consume_indices(context.dispatcher, range_count, || BoundConsumer {
            kept: Arc::clone(&kept),
            run_lowest_keys: Arc::clone(&run_lowest_keys),
            range_sums: Vec::new(),
            range_chunks: Vec::new(),
            least_listed: least_to_list,
            sampled_bounds: Vec::new(),
            customers: Vec::new(),
            orders: Vec::new(),
        })?;
        // Every worker listed the customers with its least bound or more,
        // so every customer with the largest of these or more is listed.
        let least_listed = bound_consumers
            .iter()
            .filter_map(|consumer| consumer.least_listed)
            .max()
            .unwrap_or(0);
        let mut first_places = Vec::with_capacity(bound_consumers.len());
        let mut order_parts = Vec::with_capacity(bound_consumers.len());
        let listed_customers: usize = bound_consumers
            .iter()
            .map(|consumer| consumer.customers.len())
            .sum();
        let mut bounds = Vec::with_capacity(listed_customers);
        let mut keys = Vec::with_capacity(listed_customers);
        for consumer in bound_consumers {
            first_places.push(keys.len() as u32);
            for (bound, key) in consumer.customers {
                bounds.push(AtomicU64::new(bound));
                keys.push(key);
            }
            order_parts.push(consumer.orders);
        }

        // The orders of the customers with the largest bounds are read
        // first, from the row groups their keys lie in: what these customers
        // bring in is the least the other customers' bounds are held
        // against. Which bounds are the largest is told from a part of them.
        let primed_customers = wanted.saturating_mul(PRIMED_PER_WANTED);
        let mut sampled_bounds: Vec<u64> = bounds
            .iter()
            .step_by(bounds.len().div_ceil(PRIMING_SAMPLES).max(1))
            .map(|bound| bound.load(Ordering::Relaxed))
            .collect();
        let primed_samples = (primed_customers as u128 * sampled_bounds.len() as u128)
            .div_ceil(bounds.len().max(1) as u128) as usize;
        let least_primed = if primed_samples == 0 {
            u64::MAX
        } else if primed_samples >= sampled_bounds.len() {
            0
        } else {
            *sampled_bounds
                .select_nth_unstable_by_key(primed_samples - 1, |bound| Reverse(*bound))
                .1
        };
        let mut primed = Vec::new();
        for (part, first_place) in order_parts.iter().zip(&first_places) {
            for order in part {
                let place = order.place + first_place;
                if bounds[place as usize].load(Ordering::Relaxed) & !ALL_READ >= least_primed {
                    bounds[place as usize].fetch_or(ALL_READ, Ordering::Relaxed);
                    primed.push(OrderToRead { place, ..*order });
                }
            }
        }
        let mut primed_groups = Vec::new();
        for order in &primed {
            let mut place = line_key_ranges.partition_point(|(_, highest, _)| *highest < order.key);
            while let Some((lowest, _, index)) = line_key_ranges.get(place)
                && *lowest <= order.key
            {
                primed_groups.push(*index);
                place += 1;
            }
        }
        primed_groups.sort_unstable();
        primed_groups.dedup();
        let listed_customers = Arc::new(ListedCustomers { bounds, keys });
        let best = Arc::new(BestCustomers::new(wanted));
        let primed = Arc::new(OrdersToRead::new(&[primed], &[0]));
        // The other orders are laid out by key while the first are read.
        let (to_read, primed_scan) = std::thread::scope(|scope| {
            let to_read = scope.spawn(|| OrdersToRead::new(&order_parts, &first_places));
            let primed_scan = scan_some_row_groups(
                context.dispatcher,
                &line_items,
                Some(primed_groups),
                &line_columns,
                || create_line_consumer(&primed, true, &listed_customers, &best),
            );
            (
                to_read.join().expect("laying orders out does not panic"),
                primed_scan,
            )
        });
        primed_scan?;
        let least_bound = best
            .least
            .load(Ordering::Relaxed)
            .div_ceil(whole_share as u64);
        if least_bound >= least_listed {
            break (listed_customers, Arc::new(to_read), best);
        }
        least_to_list = Some(least_bound);
    };
    scan_row_groups(context.dispatcher, &line_items, &line_columns, || {
        create_line_consumer(&to_read, false, &listed_customers, &best)
    })?;
    let mut best_customers = best
        .best
        .lock()
        .expect("no holder of the lock panics")
        .clone();
    best_customers
        .sort_unstable_by_key(|(revenue, customer)| (std::cmp::Reverse(*revenue), *customer));

    // Each of the best customers is read from the row groups whose range of
    // keys its key lies in.
    let mut wanted_customers: Vec<u32> = best_customers
        .iter()
        .map(|(_, customer)| *customer)
        .collect();
    wanted_customers.sort_unstable();
    let customer_groups: Vec<usize> = customer_row_groups
        .iter()
        .filter(|(lowest, highest, _)| {
            wanted_customers
                .iter()
                .any(|key| (*lowest..=*highest).contains(&i64::from(*key)))
        })
        .map(|(_, _, index)| *index)
        .collect();
    let name = context.find_column(&customers, "c_name")?;
    let address = context.find_column(&customers, "c_address")?;
    let nation = context.find_column(&customers, "c_nationkey")?;
    let phone = context.find_column(&customers, "c_phone")?;
    let account_balance = context.find_column(&customers, "c_acctbal")?;
    let comment = context.find_column(&customers, "c_comment")?;
    let wanted_customers = Arc::new(wanted_customers);
    let found: Vec<FoundCustomer> = scan_some_row_groups(
        context.dispatcher,
        &customers,
        Some(customer_groups),
        &[
            customer_key,
            name,
            address,
            nation,
            phone,
            account_balance,
            comment,
        ],
        || CustomerConsumer {
            key: customer_key,
            name,
            address,
            nation,
            phone,
            account_balance,
            comment,
            wanted: Arc::clone(&wanted_customers),
            found: Vec::new(),
        },
    )?
    .into_iter()
    .flat_map(|consumer| consumer.found)
    .collect();

    let mut keys = Vec::with_capacity(best_customers.len());
    let mut names = Vec::with_capacity(best_customers.len());
    let mut revenues = Vec::with_capacity(best_customers.len());
    let mut account_balances = Vec::with_capacity(best_customers.len());
    let mut nation_names = Vec::with_capacity(best_customers.len());
    let mut addresses = Vec::with_capacity(best_customers.len());
    let mut phones = Vec::with_capacity(best_customers.len());
    let mut comments = Vec::with_capacity(best_customers.len());
    for (revenue, key) in &best_customers {
        // A customer that is missing, or there twice, or of a nation that
        // is, is not one row of the result.
        let mut rows = found.iter().filter(|customer| customer.key == *key);
        let (Some(customer), None) = (rows.next(), rows.next()) else {
            return Err(Error::Unsupported(
                "a customer of an order is not one row of the customers".into(),
            ));
        };
        let mut of_nation = nations
            .iter()
            .filter(|(nation_key, _)| *nation_key == customer.nation_key);
        let (Some((_, nation_name)), None) = (of_nation.next(), of_nation.next()) else {
            return Err(Error::Unsupported(
                "a customer's nation is not one row of the nations".into(),
            ));
        };
        keys.push(i64::from(*key));
        names.push(customer.name.clone());
        revenues.push(i128::from(*revenue));
        account_balances.push(i128::from(customer.account_balance));
        nation_names.push(nation_name.clone());
        addresses.push(customer.address.clone());
        phones.push(customer.phone.clone());
        comments.push(customer.comment.clone());
    }
    ResultValues::build_batch(
        context.result_columns,
        vec![
            ResultValues::Int64(keys),
            ResultValues::Text(names),
            ResultValues::Decimal(revenues),
            ResultValues::Decimal(account_balances),
            ResultValues::Text(nation_names),
            ResultValues::Text(addresses),
            ResultValues::Text(phones),
            ResultValues::Text(comments),
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orders_set_apart_are_listed_by_the_range_of_their_customer() {
        let chunks = Arc::new(OrderChunks::new(200, 1, 4).unwrap());
        let mut by_range = OrdersByRange::new(Arc::clone(&chunks), 4);
        let staged: Vec<u64> = (0..200u32)
            .flat_map(|index| {
                KeptOrder {
                    customer: (index % 2) << CUSTOMERS_PER_RANGE_BITS | index,
                    total: index,
                    key_distance: index,
                    run: 0,
                }
                .pack()
            })
            .collect();

        by_range.set_apart(&staged).unwrap();

        let kept = KeptOrders {
            chunks,
            by_worker: vec![by_range],
        };
        let mut range_chunks = Vec::new();
        kept.list_range_chunks(1, &mut range_chunks);
        let mut totals: Vec<u32> = range_chunks
            .iter()
            .flat_map(|(chunk, len, _)| kept.chunks.iter_orders(*chunk, *len))
            .map(|order| order.total)
            .collect();
        totals.sort_unstable();
        let expected: Vec<u32> = (0..200).filter(|index| index % 2 == 1).collect();
        assert_eq!(totals, expected);
    }

    #[test]
    fn the_orders_with_keys_in_a_range_are_found_in_key_order() {
        let order = |key, place| OrderToRead {
            key,
            total: 0,
            place,
        };
        let parts = [
            vec![order(900, 2), order(7, 0)],
            vec![order(40, 1), order(41, 0)],
        ];
        let orders = OrdersToRead::new(&parts, &[0, 10]);
        let mut found = Vec::new();

        orders.find_in_range(8, 900, &mut found);

        let keys_and_places: Vec<(i64, u32)> =
            found.iter().map(|order| (order.key, order.place)).collect();
        assert_eq!(keys_and_places, [(40, 11), (41, 10), (900, 2)]);
    }
}
