//! How many customers have each count of orders, among the orders whose
//! comment does not hold given words one after another.
//!
//! Every order is read and every comment searched, so the work is in what
//! is done once an order:
//!
//! - A row group's comments are searched for the first word as they lie
//!   end to end; the other words are looked for only in a comment that has
//!   the first.
//! - A count is kept per customer key. The orders' customer keys come in no
//!   order and the counts take far more memory than a processor keeps at
//!   hand, so no count is touched as its order is read: a worker sets its
//!   keys apart by range of the counts, 16 bits a key, and each range is
//!   then counted by one worker with all the range's keys before it.
//! - The customers are read last: each one's count is looked up, and the
//!   customers of each count are counted.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use dispatch::DataFlowDispatcher;
use dispatch::memory::{Slab, SlabAllocator};

use super::columns::{ByteArrayChunk, DeltaReader};
use super::result::ResultValues;
use super::scan::{
    IndexConsumer, RowGroupConsumer, RowGroupPages, consume_indices, scan_row_groups,
};
use super::{Error, Literals, QueryContext};

pub const STATEMENT: &str = include_str!("statements/order_counts.sql");

/// How many keys one range of the counts covers: what 16 bits tell apart,
/// so that a key set apart in its range takes that many.
const KEYS_PER_RANGE: usize = 1 << 16;

/// How many keys of one range a worker sets apart side by side before it
/// takes more room for the range.
const ENTRIES_PER_CHUNK: usize = 4096;

/// Things the workers made in memory of their pool, which only a worker
/// gives back: when this goes, each worker lets go of one of them.
struct WorkerHeld<T: Send + 'static> {
    dispatcher: DataFlowDispatcher,
    /// A place a maker, filled while the things are made.
    being_made: Vec<Mutex<Option<T>>>,
    /// The same things once they are made, for all workers to read.
    made: Vec<T>,
}

impl<T: Send + 'static> WorkerHeld<T> {
    /// Nothing made yet, with a place for each worker of `dispatcher`.
    fn new(dispatcher: &DataFlowDispatcher) -> Self {
        Self {
            dispatcher: dispatcher.clone(),
            being_made: (0..dispatcher.worker_count())
                .map(|_| Mutex::new(None))
                .collect(),
            made: Vec::new(),
        }
    }

    /// Ends the making: the things are only read from here on.
    fn finish_making(&mut self) {
        let made = std::mem::take(&mut self.being_made)
            .into_iter()
            .filter_map(|thing| thing.into_inner().expect("no holder of the lock panics"));
        self.made.extend(made);
    }
}

impl<T: Send + 'static> Drop for WorkerHeld<T> {
    fn drop(&mut self) {
        self.finish_making();
        let held: Vec<Mutex<Option<T>>> = std::mem::take(&mut self.made)
            .into_iter()
            .map(|thing| Mutex::new(Some(thing)))
            .collect();
        let held = Arc::new(held);
        let dropped = consume_indices(&self.dispatcher, held.len(), || HeldDropper {
            held: Arc::clone(&held),
        });
        if dropped.is_err() {
            // What no worker let go of stays taken: it cannot be given
            // back from here.
            std::mem::forget(held);
        }
    }
}

/// Lets go of what the workers hold: each worker of one thing.
struct HeldDropper<T> {
    held: Arc<Vec<Mutex<Option<T>>>>,
}

impl<T: Send + 'static> IndexConsumer for HeldDropper<T> {
    fn consume(&mut self, place: usize) -> Result<(), Error> {
        let thing = self.held[place]
            .lock()
            .expect("no holder of the lock panics")
            .take();
        drop(thing);
        Ok(())
    }
}

/// The customer keys one worker read, set apart by range of the counts:
/// each range's keys lie side by side in chunks, as their low 16 bits.
///
/// The chunks are memory of the workers' pool: a worker makes one of these,
/// and a worker lets go of it.
struct KeysByRange {
    allocator: SlabAllocator,
    /// Per range, where its next key goes and where its last chunk ends.
    cursors: Vec<(*mut u16, *mut u16)>,
    /// Per range, its chunks, each with room for [`ENTRIES_PER_CHUNK`]
    /// keys.
    chunks: Vec<Vec<Slab>>,
}

// SAFETY: the pointers point into the chunks, which this owns. Keys are
// written through them with the whole of this borrowed for writing, and
// read with it borrowed for reading.
unsafe impl Send for KeysByRange {}
// SAFETY: as above.
unsafe impl Sync for KeysByRange {}

impl KeysByRange {
    /// No keys yet, of `range_count` ranges. Called on a worker.
    fn new(range_count: usize) -> Self {
        Self {
            allocator: SlabAllocator::new(false),
            cursors: vec![(std::ptr::null_mut(), std::ptr::null_mut()); range_count],
            chunks: (0..range_count).map(|_| Vec::new()).collect(),
        }
    }

    /// Sets `keys` apart. A key past the last range is of no customer and
    /// is left out.
    fn set_apart(&mut self, keys: &[u32]) {
        for key in keys {
            let range = *key as usize / KEYS_PER_RANGE;
            let Some((place, end)) = self.cursors.get_mut(range) else {
                continue;
            };
            if place == end {
                let mut chunk = self
                    .allocator
                    .get_aligned_slab(2 * ENTRIES_PER_CHUNK, 64, false);
                *place = chunk.as_mut_slice().as_mut_ptr().cast();
                // SAFETY: the chunk holds that many keys.
                *end = unsafe { place.add(ENTRIES_PER_CHUNK) };
                self.chunks[range].push(chunk);
            }
            // SAFETY: `place` is before the end of the range's last chunk,
            // which no one else reads or writes meanwhile.
            unsafe {
                place.write(*key as u16);
                *place = place.add(1);
            }
        }
    }

    /// The keys set apart in `range`, a chunk after another.
    fn read_range(&self, range: usize) -> impl Iterator<Item = &[u16]> {
        let chunks = &self.chunks[range];
        let (next_place, _) = self.cursors[range];
        chunks.iter().enumerate().map(move |(place, chunk)| {
            // SAFETY: a chunk is aligned for keys, and each of its keys
            // before the range's next place was written.
            let (_, keys, _) = unsafe { chunk.as_slice().align_to::<u16>() };
            if place + 1 == chunks.len() {
                &keys[..(next_place as usize - keys.as_ptr() as usize) / 2]
            } else {
                keys
            }
        })
    }
}

/// How many orders were counted for each key of one range, in as little
/// memory as tells them apart, so that the processor keeps it at hand: a
/// count's low 8 bits, and the rest for the few counts that go past them.
struct CountsAtHand {
    low_counts: Vec<u8>,
    high_counts: Vec<u8>,
    /// Set once a count went past 16 bits.
    has_overflowed: bool,
}

impl CountsAtHand {
    fn new() -> Self {
        Self {
            low_counts: vec![0; KEYS_PER_RANGE],
            high_counts: vec![0; KEYS_PER_RANGE],
            has_overflowed: false,
        }
    }

    /// Counts one more order for each of `keys`, the low 16 bits of keys of
    /// the range.
    fn add_orders(&mut self, keys: &[u16]) {
        for key in keys {
            let key = usize::from(*key);
            let count_after = self.low_counts[key].wrapping_add(1);
            self.low_counts[key] = count_after;
            if count_after == 0 {
                self.high_counts[key] = self.high_counts[key].wrapping_add(1);
                self.has_overflowed |= self.high_counts[key] == 0;
            }
        }
    }

    /// Forgets every order counted.
    fn clear(&mut self) {
        self.low_counts.fill(0);
        self.high_counts.fill(0);
    }
}

/// How many orders each customer of one range has, 16 bits a key, and a bit
/// a key for the customers that were read. In memory of the workers' pool.
struct RangeCounts {
    /// What the pointers point into.
    _memory: Slab,
    counts: *const u16,
    customers_read: *const AtomicU64,
}

// SAFETY: the pointers point into the memory this owns. The counts are
// written before this is made and only read afterwards; the bits are
// atomic.
unsafe impl Send for RangeCounts {}
// SAFETY: as above.
unsafe impl Sync for RangeCounts {}

impl RangeCounts {
    /// The counts `counted`, with no customer read. Called on a worker.
    fn new(allocator: &mut SlabAllocator, counted: &CountsAtHand) -> Self {
        let counts_bytes = 2 * KEYS_PER_RANGE;
        let mut memory = allocator.get_aligned_slab(counts_bytes + KEYS_PER_RANGE / 8, 64, false);
        let (counts, customers_read) = memory.as_mut_slice().split_at_mut(counts_bytes);
        customers_read.fill(0);
        // SAFETY: the memory is aligned for either, and holds only numbers.
        let (_, counts, _) = unsafe { counts.align_to_mut::<u16>() };
        for ((count, low), high) in counts
            .iter_mut()
            .zip(&counted.low_counts)
            .zip(&counted.high_counts)
        {
            *count = u16::from(*high) << 8 | u16::from(*low);
        }
        Self {
            counts: counts.as_ptr(),
            customers_read: customers_read.as_ptr().cast(),
            _memory: memory,
        }
    }

    /// Notes that the customers `keys`, all of this range, were read.
    /// False when one of them was read before. Keys that follow one
    /// another are noted together.
    fn note_customers_read(&self, keys: &[u32]) -> bool {
        // SAFETY: the bits follow the counts in the memory this owns, a
        // bit a key of the range.
        let words = unsafe { std::slice::from_raw_parts(self.customers_read, KEYS_PER_RANGE / 64) };
        let mut are_new = true;
        let mut word = 0;
        let mut bits = 0u64;
        for key in keys {
            let key = *key as usize % KEYS_PER_RANGE;
            if key / 64 != word {
                are_new &= words[word].fetch_or(bits, Ordering::Relaxed) & bits == 0;
                word = key / 64;
                bits = 0;
            }
            let bit = 1 << (key % 64);
            are_new &= bits & bit == 0;
            bits |= bit;
        }
        are_new & (words[word].fetch_or(bits, Ordering::Relaxed) & bits == 0)
    }

    /// How many orders the customer `key`, of this range, has.
    fn read(&self, key: u32) -> u16 {
        // SAFETY: the memory holds a count for each key of the range.
        unsafe { *self.counts.add(key as usize % KEYS_PER_RANGE) }
    }
}

/// The ranges one worker counted.
struct CountedRanges {
    allocator: SlabAllocator,
    /// Each range counted, by its number.
    ranges: Vec<(usize, RangeCounts)>,
    has_overflowed: bool,
}

/// Every range's counts, found by range.
struct OrderCounts {
    counted: WorkerHeld<CountedRanges>,
    /// Per range, which worker's ranges it is among, and where.
    places: Vec<(u32, u32)>,
}

impl OrderCounts {
    /// The counts of the `range_count` ranges that `counted` holds. Fails
    /// for a count that went past 16 bits.
    fn new(counted: WorkerHeld<CountedRanges>, range_count: usize) -> Result<Self, Error> {
        if counted.made.iter().any(|ranges| ranges.has_overflowed) {
            return Err(Error::Unsupported(
                "a customer has more orders than a count of 16 bits holds".into(),
            ));
        }
        let mut places = vec![(0, 0); range_count];
        for (worker, ranges) in counted.made.iter().enumerate() {
            for (place, (range, _)) in ranges.ranges.iter().enumerate() {
                places[*range] = (worker as u32, place as u32);
            }
        }
        Ok(Self { counted, places })
    }

    /// The counts of `range`; none for a range past the last.
    fn find_range(&self, range: usize) -> Option<&RangeCounts> {
        let (worker, place) = self.places.get(range)?;
        Some(&self.counted.made[*worker as usize].ranges[*place as usize].1)
    }
}

/// Sets apart the customer keys of the orders whose comment does not hold
/// the words.
struct OrderConsumer {
    customer_key: usize,
    comment: usize,
    words: Arc<Vec<String>>,
    range_count: usize,
    keys_of_workers: Arc<WorkerHeld<KeysByRange>>,
    /// Which of the workers' places this consumer's keys are in.
    place: usize,
    customer_keys: Vec<u32>,
    rows_with_words: Vec<usize>,
}

impl RowGroupConsumer for OrderConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let row_count = row_group.row_count();
        if row_count == 0 {
            return Ok(());
        }
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.customer_key)?;
        if lowest_key < 0 || highest_key > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a customer key does not fit 32 bits".into(),
            ));
        }
        self.rows_with_words.clear();
        ByteArrayChunk::find_rows_holding(
            row_group.column(self.comment)?,
            &self.words,
            &mut self.rows_with_words,
        )?;
        self.customer_keys.resize(row_count, 0);
        DeltaReader::new(row_group.column(self.customer_key)?)?.read_u32(&mut self.customer_keys);
        // An order that does not count is given a key past every range.
        for row in &self.rows_with_words {
            self.customer_keys[*row] = u32::MAX;
        }
        self.keys_of_workers.being_made[self.place]
            .lock()
            .expect("no holder of the lock panics")
            .get_or_insert_with(|| KeysByRange::new(self.range_count))
            .set_apart(&self.customer_keys);
        Ok(())
    }
}

/// Counts the orders of the keys every worker set apart, a range at a time.
struct RangeCounter {
    keys_of_workers: Arc<WorkerHeld<KeysByRange>>,
    counted_ranges: Arc<WorkerHeld<CountedRanges>>,
    /// Which of the workers' places this consumer's ranges are in.
    place: usize,
    at_hand: CountsAtHand,
}

impl IndexConsumer for RangeCounter {
    fn consume(&mut self, range: usize) -> Result<(), Error> {
        self.at_hand.clear();
        for keys_by_range in &self.keys_of_workers.made {
            for keys in keys_by_range.read_range(range) {
                self.at_hand.add_orders(keys);
            }
        }
        let mut counted_ranges = self.counted_ranges.being_made[self.place]
            .lock()
            .expect("no holder of the lock panics");
        let counted_ranges = counted_ranges.get_or_insert_with(|| CountedRanges {
            allocator: SlabAllocator::new(false),
            ranges: Vec::new(),
            has_overflowed: false,
        });
        let range_counts = RangeCounts::new(&mut counted_ranges.allocator, &self.at_hand);
        counted_ranges.ranges.push((range, range_counts));
        counted_ranges.has_overflowed |= self.at_hand.has_overflowed;
        Ok(())
    }
}

/// Counts the customers of each count of orders.
struct CustomerConsumer {
    key: usize,
    counts: Arc<OrderCounts>,
    /// How many customers read have as many orders as the place.
    customers_by_count: Vec<u64>,
    keys: Vec<u32>,
}

impl RowGroupConsumer for CustomerConsumer {
    fn consume(&mut self, row_group: &RowGroupPages) -> Result<(), Error> {
        let row_count = row_group.row_count();
        if row_count == 0 {
            return Ok(());
        }
        let (lowest_key, highest_key) = row_group.read_integer_bounds(self.key)?;
        if lowest_key < 0 || highest_key > i64::from(u32::MAX) {
            return Err(Error::Unsupported(
                "a customer key does not fit 32 bits".into(),
            ));
        }
        self.keys.resize(row_count, 0);
        DeltaReader::new(row_group.column(self.key)?)?.read_u32(&mut self.keys);
        // The keys mostly follow one another: those of one range are
        // taken together.
        for keys in self
            .keys
            .chunk_by(|key, next| *key as usize / KEYS_PER_RANGE == *next as usize / KEYS_PER_RANGE)
        {
            let range_counts = self
                .counts
                .find_range(keys[0] as usize / KEYS_PER_RANGE)
                .ok_or_else(|| Error::Unsupported("a key above the largest".into()))?;
            // A key read twice is of two customers.
            if !range_counts.note_customers_read(keys) {
                return Err(Error::Unsupported("two customers share a key".into()));
            }
            for key in keys {
                let order_count = usize::from(range_counts.read(*key));
                if order_count >= self.customers_by_count.len() {
                    self.customers_by_count.resize(order_count + 1, 0);
                }
                self.customers_by_count[order_count] += 1;
            }
        }
        Ok(())
    }
}

pub fn run(context: &QueryContext<'_>, literals: &Literals) -> Result<RecordBatch, Error> {
    let words: Vec<String> = literals
        .read_text(0)
        .strip_prefix('%')
        .and_then(|rest| rest.strip_suffix('%'))
        .filter(|words| !words.contains(['_', '\\']))
        .map(|words| words.split('%').map(str::to_string).collect())
        .filter(|words: &Vec<String>| words.iter().all(|word| !word.is_empty()))
        .ok_or_else(|| Error::Unsupported("the pattern is not words between %".into()))?;
    let words = Arc::new(words);

    // Listing the orders' many row groups takes a while: it is done beside
    // the reading of the customers' bounds.
    let (customers, customer_key, range_count, orders) = std::thread::scope(|scope| {
        let orders = scope.spawn(|| context.load_table("orders"));
        let customers = context.load_table("customer")?;
        let customer_key = context.find_column(&customers, "c_custkey")?;
        let mut largest_key = 0;
        for row_group in customers.row_groups() {
            let (lowest, highest) = RowGroupPages::read_bounds_of(row_group, customer_key)?;
            if lowest < 0 {
                return Err(Error::Unsupported("a negative key".into()));
            }
            largest_key = largest_key.max(highest);
        }
        // A key is told from no key by its range: the last range is left
        // free.
        let range_count = usize::try_from(largest_key)
            .ok()
            .filter(|largest_key| *largest_key < u32::MAX as usize - KEYS_PER_RANGE)
            .map(|largest_key| largest_key / KEYS_PER_RANGE + 1)
            .ok_or_else(|| Error::Unsupported("too many customer keys".into()))?;
        let orders = orders.join().expect("listing row groups does not panic")?;
        Ok((customers, customer_key, range_count, orders))
    })?;
    let order_customer = context.find_column(&orders, "o_custkey")?;
    let comment = context.find_column(&orders, "o_comment")?;
    let mut keys_of_workers = Arc::new(WorkerHeld::new(context.dispatcher));
    let next_place = AtomicUsize::new(0);
    scan_row_groups(
        context.dispatcher,
        &orders,
        &[order_customer, comment],
        || OrderConsumer {
            customer_key: order_customer,
            comment,
            words: Arc::clone(&words),
            range_count,
            keys_of_workers: Arc::clone(&keys_of_workers),
            place: next_place.fetch_add(1, Ordering::Relaxed),
            customer_keys: Vec::new(),
            rows_with_words: Vec::new(),
        },
    )?;
    Arc::get_mut(&mut keys_of_workers)
        .expect("the scan's consumers are gone")
        .finish_making();

    let counted_ranges = Arc::new(WorkerHeld::new(context.dispatcher));
    let next_place = AtomicUsize::new(0);
    consume_indices(context.dispatcher, range_count, || RangeCounter {
        keys_of_workers: Arc::clone(&keys_of_workers),
        counted_ranges: Arc::clone(&counted_ranges),
        place: next_place.fetch_add(1, Ordering::Relaxed),
        at_hand: CountsAtHand::new(),
    })?;
    drop(keys_of_workers);
    let mut counted_ranges =
        Arc::into_inner(counted_ranges).expect("the consumers of the ranges are gone");
    counted_ranges.finish_making();
    let counts = Arc::new(OrderCounts::new(counted_ranges, range_count)?);

    let consumers = scan_row_groups(context.dispatcher, &customers, &[customer_key], || {
        CustomerConsumer {
            key: customer_key,
            counts: Arc::clone(&counts),
            customers_by_count: Vec::new(),
            keys: Vec::new(),
        }
    })?;
    let mut customers_by_count: Vec<u64> = Vec::new();
    for consumer in &consumers {
        if consumer.customers_by_count.len() > customers_by_count.len() {
            customers_by_count.resize(consumer.customers_by_count.len(), 0);
        }
        for (total, customers) in customers_by_count
            .iter_mut()
            .zip(&consumer.customers_by_count)
        {
            *total += customers;
        }
    }
    let mut rows: Vec<(i64, i64)> = customers_by_count
        .iter()
        .enumerate()
        .filter(|(_, customers)| **customers > 0)
        .map(|(order_count, customers)| (order_count as i64, *customers as i64))
        .collect();
    rows.sort_unstable_by_key(|(order_count, customers)| {
        (
            std::cmp::Reverse(*customers),
            std::cmp::Reverse(*order_count),
        )
    });
    ResultValues::build_batch(
        context.result_columns,
        vec![
            ResultValues::Int64(rows.iter().map(|(order_count, _)| *order_count).collect()),
            ResultValues::Int64(rows.iter().map(|(_, customers)| *customers).collect()),
        ],
    )
}

#[cfg(test)]
mod tests {
    use dispatch::memory::init_test_free_pool;

    use super::*;

    #[test]
    fn keys_set_apart_are_read_by_range_as_their_low_bits() {
        init_test_free_pool(4);
        let mut keys_by_range = KeysByRange::new(4);

        keys_by_range.set_apart(&[7, 65_536 + 9, 3, u32::MAX, 65_536 + 9]);

        let read_keys = |range: usize| keys_by_range.read_range(range).collect::<Vec<_>>().concat();
        assert_eq!(read_keys(0), [7, 3]);
        assert_eq!(read_keys(1), [9, 9]);
        assert_eq!(read_keys(2), [] as [u16; 0]);
    }

    #[test]
    fn a_range_keeps_more_keys_than_a_chunk_holds() {
        init_test_free_pool(4);
        let mut keys_by_range = KeysByRange::new(2);
        let keys: Vec<u32> = (0..10_000).collect();

        keys_by_range.set_apart(&keys);
        keys_by_range.set_apart(&[70_000]);

        let keys_read: Vec<u32> = keys_by_range
            .read_range(0)
            .flatten()
            .map(|key| u32::from(*key))
            .collect();
        assert_eq!(keys_read, keys);
    }

    #[test]
    fn the_orders_of_a_range_are_counted_by_customer() {
        init_test_free_pool(4);
        let mut allocator = SlabAllocator::new(false);
        let mut at_hand = CountsAtHand::new();

        at_hand.add_orders(&[9, 2, 9]);
        at_hand.add_orders(&[7; 300]);
        let range_counts = RangeCounts::new(&mut allocator, &at_hand);

        let order_counts = [2, 5, 9, 65_536 + 9, 7].map(|key| range_counts.read(key));
        assert_eq!(order_counts, [1, 0, 2, 2, 300]);
        assert!(!at_hand.has_overflowed);
    }

    #[test]
    fn a_customer_with_more_orders_than_a_count_holds_is_noticed() {
        let mut at_hand = CountsAtHand::new();

        at_hand.add_orders(&vec![3; 1 << 16]);

        assert!(at_hand.has_overflowed);
    }

    #[test]
    fn a_customer_read_twice_is_noticed() {
        init_test_free_pool(4);
        let mut allocator = SlabAllocator::new(false);
        let range_counts = RangeCounts::new(&mut allocator, &CountsAtHand::new());

        let are_new = [
            range_counts.note_customers_read(&[4, 5, 6, 200, 7]),
            range_counts.note_customers_read(&[8, 9]),
            range_counts.note_customers_read(&[300, 5]),
            range_counts.note_customers_read(&[10, 10]),
        ];

        assert_eq!(are_new, [true, true, false, false]);
    }
}
