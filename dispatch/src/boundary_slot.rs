//! A shared scalar boundary that lets one operator prune another operator's
//! scan while the query is running.
//!
//! Some useful filter values do not exist when a query is planned. They emerge
//! only after execution starts:
//!
//! - a Top-N learns its current Nth-best leading sort key as rows arrive;
//! - a hash join learns the minimum and maximum build keys only after every
//!   build worker has finished.
//!
//! A [`BoundarySlot`] is the small piece of shared state that carries such a
//! value from the operator that discovers it (the **producer**) to scans that
//! can use it (the **consumers**). The plan compiler gives both ends the same
//! `Arc<BoundarySlot>`:
//!
//! ```text
//!                         one shared Arc
//!
//!     producer  ───────►  BoundarySlot  ───────►  consumer scan(s)
//!     Top-N or join       Option<Scalar>          row-group pruning
//! ```
//!
//! The slot carries only the value. It deliberately does not carry a column or
//! comparison operator: those belong to each consumer. This lets the same type
//! represent all of these relationships:
//!
//! ```text
//!     Top-N boundary ───────────────► scan compares < or >
//!
//!                         ┌─ min ───► scan compares >=
//!     sealed join build ──┤
//!                         └─ max ───► scan compares <=
//! ```
//!
//! # Lifecycle and correctness
//!
//! A slot starts **unarmed** (`None`). An unarmed consumer prunes nothing, so
//! publication is always an optimization rather than a correctness event.
//!
//! Top-N boundaries are published repeatedly, but only when the new value is
//! tighter than the old one. Consequently, a concurrent scan that observes an
//! older value merely prunes less work. Join bounds are published once, after
//! the build seals and the extrema are final; publishing a partial build bound
//! would be unsafe because it could discard a probe row that matches a later
//! build row.
//!
//! ```text
//!     unarmed ──► first safe boundary ──► tighter boundary ──► ...
//!       None          Some(value)            Some(value)
//!       │                 │                       │
//!       └─ no pruning     └─ safe pruning        └─ more pruning
//! ```
//!
//! The `RwLock` makes publication and snapshot reads thread-safe. Reading
//! clones the Arrow scalar's reference-counted array, not its underlying data.
//!
//! # Reading on every worker
//!
//! A read of the slot writes twice to memory every reader shares: the lock,
//! and the reference count of the scalar's array. A consumer that reads the
//! boundary once per row group, on every worker of a pool, spends most of
//! that read waiting for those cache lines. Such a consumer keeps a
//! [`BoundaryReader`] per worker: it holds the boundary it last read, and
//! reads the slot again only once the slot's [version](BoundarySlot::version)
//! says the boundary has changed.

use arrow::compute::kernels::cmp;
use arrow_array::{Array, ArrayRef, Datum, Scalar};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

/// The producer-to-consumer cell for one runtime boundary value.
///
/// A logical producer may have many worker instances, and any number of scans
/// may consume the result. Producers publish through [`Self::publish_value`]
/// or [`Self::publish_if_tighter`]; consumers call [`Self::boundary`] whenever
/// they are about to decide whether work can be skipped.
///
/// The slot does not coordinate operator scheduling. In particular, the hash
/// join's separate build-ready gate prevents probing before its table is
/// complete. This type only publishes the scalar used for pruning.
#[derive(Debug, Default)]
pub struct BoundarySlot {
    /// The currently published one-value Arrow scalar. `None` means consumers
    /// must proceed without boundary pruning.
    boundary: RwLock<Option<Scalar<ArrayRef>>>,
    version: BoundaryVersion,
}

/// How many times a slot's boundary has changed. It is written with the
/// slot's lock held for writing, and has cache lines to itself: every read of
/// the slot writes the lock, and a load of the version waits for none of
/// them.
#[derive(Debug, Default)]
#[repr(align(128))]
struct BoundaryVersion(AtomicU64);

impl BoundarySlot {
    /// Create an unarmed slot. Consumers initially observe `None` and prune
    /// nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Return a snapshot of the current boundary, or `None` if no safe value
    /// has been published yet.
    ///
    /// The returned scalar owns a clone of the underlying `ArrayRef`, so the
    /// lock is released before the consumer evaluates its comparison.
    pub fn boundary(&self) -> Option<Scalar<ArrayRef>> {
        self.boundary
            .read()
            .expect("boundary slot poisoned")
            .clone()
    }

    /// How many times the boundary has changed since the slot was created.
    /// It is a load of memory that only a publication that changes the
    /// boundary writes, so whoever holds the boundary of a version tells
    /// with it, at no cost to the slot's other readers, whether the slot
    /// still holds that boundary.
    pub fn version(&self) -> u64 {
        self.version.0.load(Ordering::Acquire)
    }

    /// Replace the boundary `guard` locks with `boundary`, as one more
    /// version of it.
    fn replace_boundary(&self, guard: &mut Option<Scalar<ArrayRef>>, boundary: Scalar<ArrayRef>) {
        *guard = Some(boundary);
        self.version.0.fetch_add(1, Ordering::Release);
    }

    /// Publish a final boundary unconditionally.
    ///
    /// `boundary` must be a one-element array. This path is for a producer that
    /// computes the exact value over complete input—for example, a hash join
    /// publishing its build-key minimum or maximum after the final gather
    /// arrival. Callers must not publish a partial bound that could later widen.
    pub fn publish_value(&self, boundary: ArrayRef) {
        debug_assert_eq!(boundary.len(), 1);
        let mut guard = self.boundary.write().expect("boundary slot poisoned");
        self.replace_boundary(&mut guard, Scalar::new(boundary));
    }

    /// Publish `new_boundary` only if it prunes at least as safely and more
    /// tightly than the current value.
    ///
    /// Top-N uses this path because its boundary improves as workers see more
    /// rows. For an ascending Top-N, a smaller value is tighter; for a
    /// descending Top-N, a larger value is tighter. Equal, null, incomparable,
    /// or type-mismatched candidates leave the current boundary unchanged.
    ///
    /// The sort direction here is used only to decide whether the value became
    /// tighter. Each scan still owns the actual comparison it applies.
    pub(crate) fn publish_if_tighter(&self, new_boundary: Scalar<ArrayRef>, descending: bool) {
        let mut guard = self.boundary.write().expect("boundary slot poisoned");
        let kernel = if descending { cmp::gt } else { cmp::lt };
        let tighter = match guard.as_ref() {
            None => true,
            Some(current) => match kernel(&new_boundary as &dyn Datum, current as &dyn Datum) {
                Ok(verdict) => verdict.is_valid(0) && verdict.value(0),
                Err(_) => false,
            },
        };
        if tighter {
            self.replace_boundary(&mut guard, new_boundary);
        }
    }
}

/// One consumer's copy of a slot's boundary, read from the slot again only
/// once the boundary there has changed (see [`BoundarySlot::version`]).
///
/// A reader is one worker's: reading through it writes no memory another
/// worker reads, where a read of the slot writes the slot's lock.
#[derive(Debug)]
pub struct BoundaryReader {
    slot: Arc<BoundarySlot>,
    /// The version of the slot's boundary that `boundary` is.
    version: u64,
    boundary: Option<Scalar<ArrayRef>>,
}

impl BoundaryReader {
    /// A reader of `slot` that holds no boundary, as a slot nothing was
    /// published to holds none.
    pub fn new(slot: Arc<BoundarySlot>) -> Self {
        Self {
            slot,
            version: 0,
            boundary: None,
        }
    }

    /// The slot's boundary, or `None` if no safe value has been published
    /// yet. A publication that returned before this was called is seen; one
    /// under way may not be, and then the boundary returned is the one
    /// before it, which prunes less and nothing it should not.
    pub fn read(&mut self) -> Option<&Scalar<ArrayRef>> {
        if self.slot.version() != self.version {
            let guard = self.slot.boundary.read().expect("boundary slot poisoned");
            // The version cannot change while the lock is held, so it is the
            // version of the boundary cloned.
            self.version = self.slot.version();
            self.boundary = guard.clone();
        }
        self.boundary.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int32Array;

    fn scalar_of(value: i32) -> Scalar<ArrayRef> {
        Scalar::new(Arc::new(Int32Array::from(vec![value])))
    }

    fn read_value(reader: &mut BoundaryReader) -> Option<i32> {
        let boundary = reader.read()?.get().0;
        Some(boundary.as_any().downcast_ref::<Int32Array>()?.value(0))
    }

    #[test]
    fn a_reader_of_a_slot_nothing_was_published_to_reads_no_boundary() {
        let slot = Arc::new(BoundarySlot::new());
        let mut reader = BoundaryReader::new(slot);

        let boundary = read_value(&mut reader);

        assert_eq!(boundary, None);
    }

    #[test]
    fn a_reader_reads_each_boundary_published_since_it_last_read() {
        let slot = Arc::new(BoundarySlot::new());
        let mut reader = BoundaryReader::new(slot.clone());

        slot.publish_if_tighter(scalar_of(10), false);
        let first = read_value(&mut reader);
        slot.publish_if_tighter(scalar_of(7), false);
        let second = read_value(&mut reader);

        assert_eq!((first, second), (Some(10), Some(7)));
    }

    #[test]
    fn a_reader_created_after_a_publication_reads_its_boundary() {
        let slot = Arc::new(BoundarySlot::new());
        slot.publish_value(Arc::new(Int32Array::from(vec![3])));
        let mut reader = BoundaryReader::new(slot);

        let boundary = read_value(&mut reader);

        assert_eq!(boundary, Some(3));
    }

    #[test]
    fn only_a_publication_that_changes_the_boundary_moves_the_version() {
        let slot = BoundarySlot::new();

        slot.publish_if_tighter(scalar_of(10), false);
        let after_the_first = slot.version();
        slot.publish_if_tighter(scalar_of(12), false);
        let after_a_looser = slot.version();
        slot.publish_if_tighter(scalar_of(7), false);
        let after_a_tighter = slot.version();

        assert_eq!(
            (after_the_first, after_a_looser, after_a_tighter),
            (1, 1, 2)
        );
    }
}
