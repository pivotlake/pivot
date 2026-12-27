//! The queues a table scan's workers claim from: one filled before any
//! worker claims, one the workers push to as they claim, and the pair of them
//! each NUMA node has in a source of the scan's work.

use super::claims::{PlannedItem, ScanClaim};
use super::scan_queues::{LazyScanQueues, ScanQueues};
use super::speculation::SpeculationTicket;
use crate::types::metadata::QueryRowGroupMetadata;
use crossbeam_deque::{Injector, Steal};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A planned queue per NUMA node.
type NodeQueues<T> = Vec<FilledQueue<T>>;

/// A queue a scan's workers claim from.
pub(super) trait ClaimQueue<T> {
    fn is_empty(&self) -> bool;

    /// One attempt to take an item, which another worker at the queue may
    /// defeat ([`Steal::Retry`]).
    fn steal(&self) -> Steal<T>;
}

/// A queue filled before any worker claims from it, which hands its items
/// out in the order it was filled in.
///
/// A claim is one add to the index the next claim takes: no other claim
/// defeats it, and it writes that index alone of what the queue's workers
/// share. A
/// scan whose filter prunes most of its row groups takes each of them off a
/// queue, on every worker it prunes on, so what a claim costs here is most
/// of what such a row group costs.
pub(super) struct FilledQueue<T> {
    items: Box<[T]>,
    next_index: NextItemIndex,
}

/// The index of the item the next claim of a [`FilledQueue`] takes, past the
/// last item once every one is claimed: each claim that found none left
/// advanced it too. Every worker at the queue writes it, so it has cache
/// lines to itself.
#[repr(align(128))]
struct NextItemIndex(AtomicUsize);

impl<T> FilledQueue<T> {
    pub(super) fn new(items: Vec<T>) -> Self {
        Self {
            items: items.into(),
            next_index: NextItemIndex(AtomicUsize::new(0)),
        }
    }
}

impl<T: Copy> ClaimQueue<T> for FilledQueue<T> {
    fn is_empty(&self) -> bool {
        self.next_index.0.load(Ordering::Relaxed) >= self.items.len()
    }

    fn steal(&self) -> Steal<T> {
        let item_index = self.next_index.0.fetch_add(1, Ordering::Relaxed);
        match self.items.get(item_index) {
            Some(item) => Steal::Success(*item),
            None => Steal::Empty,
        }
    }
}

/// How many parts a [`PinnedDeletesQueue`] is in.
pub(super) const PINNED_DELETES_QUEUE_PARTS: usize = 16;

/// A queue that a scan's workers push to as well as claim from: the row
/// groups of data files whose deletes are at hand, each holding its data
/// file's deleted rows when one falls in it.
///
/// Many workers queue the row groups of data files at the same moment, each
/// pushing a data file's one after the other, and pushes to one [`Injector`]
/// retry against one another until most of a push is retries. So the queue
/// is in parts: a worker pushes to the part its index falls on, and a claim
/// looks through the parts starting at the claiming worker's own.
///
/// A scan with no data file whose deleted positions are still to be read
/// queues none: its queues have no part and stay empty.
pub(super) struct PinnedDeletesQueue<T> {
    parts: Box<[Injector<T>]>,
    queued: QueuedCount,
}

/// How many items are in the parts of a [`PinnedDeletesQueue`] or about to be
/// pushed to one, for a claim to find the queue empty by one load. Every
/// worker at the queue writes it, so it has cache lines to itself.
#[repr(align(128))]
struct QueuedCount(AtomicUsize);

impl<T> PinnedDeletesQueue<T> {
    pub(super) fn new(part_count: usize) -> Self {
        Self {
            parts: (0..part_count).map(|_| Injector::new()).collect(),
            queued: QueuedCount(AtomicUsize::new(0)),
        }
    }

    /// The part the calling thread pushes to and claims from first.
    fn own_part(&self) -> usize {
        dispatch::worker::WORKER_IDX.get() % self.parts.len()
    }

    pub(super) fn push(&self, item: T) {
        assert!(
            !self.parts.is_empty(),
            "a scan pushes row groups with pinned deletes to a queue in parts"
        );
        // Counted before it is pushed, so the count is never below what the
        // parts hold: a claim may look for an item that is not there yet,
        // and never misses one that is.
        self.queued.0.fetch_add(1, Ordering::Release);
        self.parts[self.own_part()].push(item);
    }
}

impl<T> ClaimQueue<T> for PinnedDeletesQueue<T> {
    fn is_empty(&self) -> bool {
        self.queued.0.load(Ordering::Acquire) == 0
    }

    fn steal(&self) -> Steal<T> {
        if self.parts.is_empty() {
            return Steal::Empty;
        }
        let first = self.own_part();
        let mut lost_a_race = false;
        for offset in 0..self.parts.len() {
            let part = &self.parts[(first + offset) % self.parts.len()];
            if part.is_empty() {
                continue;
            }
            match part.steal() {
                Steal::Success(item) => {
                    self.queued.0.fetch_sub(1, Ordering::Release);
                    return Steal::Success(item);
                }
                Steal::Retry => lost_a_race = true,
                Steal::Empty => {}
            }
        }
        if lost_a_race {
            Steal::Retry
        } else {
            Steal::Empty
        }
    }
}

/// One of the two sources of work a scan plans when it starts: what is
/// expected to be in memory, or what is expected to need a read. It has two
/// queues for each NUMA node.
pub(super) struct SourceQueues {
    /// What the scan queued for each node when it started, in the order the
    /// scan claims it: row groups with no deletes, and data files awaiting
    /// deletes, a data file standing where the first of its row groups does.
    pub(super) planned: NodeQueues<PlannedItem>,
    /// Row groups of a data file whose deletes are at hand, each holding
    /// its data file's deleted rows when one falls in it, pinned while it
    /// waits. Claimed before what is planned, so the pin is short.
    pub(super) row_groups_with_pinned_deletes: Vec<PinnedDeletesQueue<QueryRowGroupMetadata>>,
}

impl SourceQueues {
    /// Claim from the queues of `node` for a worker of it: a row group with
    /// pinned deletes when the node has one, the next planned item
    /// otherwise. One attempt at one queue (see [`claim_one`]), so a queue
    /// of row groups with pinned deletes that is not empty is the only one
    /// tried, whatever comes of it. `queues` are the queues of `scan` this
    /// source is one of.
    pub(super) fn claim_from_own_node(
        &self,
        scan: &Arc<LazyScanQueues>,
        queues: &ScanQueues,
        node: usize,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> Option<ScanClaim> {
        let pinned_deletes_queue = &self.row_groups_with_pinned_deletes[node];
        if !pinned_deletes_queue.is_empty() {
            return claim_one(queues, pinned_deletes_queue, |row_group, ticket| {
                ScanClaim::admit_row_group_with_pinned_deletes(
                    queues,
                    row_group,
                    ticket,
                    node,
                    custom_stat_sender,
                )
            });
        }
        claim_one(queues, &self.planned[node], |next, ticket| {
            ScanClaim::admit_planned(scan, queues, next, ticket, node, custom_stat_sender)
        })
    }

    /// Claim for a worker of `node` from the queues of every node: a row
    /// group with pinned deletes of any node before a planned item of any,
    /// and within each the queue of `node` first (see
    /// [`claim_from_any_node`]). `queues` are the queues of `scan` this
    /// source is one of.
    pub(super) fn claim_from_every_node(
        &self,
        scan: &Arc<LazyScanQueues>,
        queues: &ScanQueues,
        node: usize,
        custom_stat_sender: &dispatch::CustomStatSender,
    ) -> Option<ScanClaim> {
        claim_from_any_node(
            queues,
            &self.row_groups_with_pinned_deletes,
            node,
            |row_group, ticket| {
                ScanClaim::admit_row_group_with_pinned_deletes(
                    queues,
                    row_group,
                    ticket,
                    node,
                    custom_stat_sender,
                )
            },
        )
        .or_else(|| {
            claim_from_any_node(queues, &self.planned, node, |next, ticket| {
                ScanClaim::admit_planned(scan, queues, next, ticket, node, custom_stat_sender)
            })
        })
    }

    /// Whether no node has a planned item left to claim.
    pub(super) fn is_planned_empty(&self) -> bool {
        self.planned.iter().all(|queue| queue.is_empty())
    }

    /// Whether no node has a row group with pinned deletes to claim for now.
    pub(super) fn is_pinned_deletes_queue_empty(&self) -> bool {
        self.row_groups_with_pinned_deletes
            .iter()
            .all(|queue| queue.is_empty())
    }

    /// Whether `node` has nothing to claim for now, planned or with pinned
    /// deletes.
    pub(super) fn is_empty_at(&self, node: usize) -> bool {
        self.planned[node].is_empty() && self.row_groups_with_pinned_deletes[node].is_empty()
    }
}

/// Claim one item of `queue`, a queue of `node`'s or another node's, for a
/// worker of `node`: `None` when the scan is throttled, the queue is empty or
/// another worker was at it, or the item claimed was pruned. A single
/// non-spinning attempt, so a hot loop does not spin on `Steal::Retry`; the
/// next call retries.
fn claim_one<T, C>(
    queues: &ScanQueues,
    queue: &impl ClaimQueue<T>,
    admit: impl FnOnce(T, SpeculationTicket<'_>) -> Option<C>,
) -> Option<C> {
    // This pre-check is a plain load; once the queue drains (every pass
    // for the rest of the query) it avoids a write to what the queue's
    // workers share per call.
    if queue.is_empty() {
        return None;
    }
    let ticket = queues.acquire_speculation_ticket()?;
    match queue.steal() {
        Steal::Success(item) => admit(item, ticket),
        // Dropping the ticket releases its reservation; the next call
        // retries.
        Steal::Retry | Steal::Empty => None,
    }
}

/// Claim from the queues of every node, the one of `node` first, until an
/// item is admitted: `None` when the scan is throttled or every queue is
/// drained.
fn claim_from_any_node<T, C>(
    queues: &ScanQueues,
    node_queues: &[impl ClaimQueue<T>],
    node: usize,
    mut admit: impl FnMut(T, SpeculationTicket<'_>) -> Option<C>,
) -> Option<C> {
    let queue_count = node_queues.len();
    // A ticket is acquired only once a non-empty queue is found; a lost
    // steal race or a queue drained under us carries it to the next
    // attempt rather than bouncing the reservation off the gate.
    let mut ticket = None;
    for offset in 0..queue_count {
        let queue = &node_queues[(node + offset) % queue_count];
        while !queue.is_empty() {
            let held = match ticket.take() {
                Some(held) => held,
                None => queues.acquire_speculation_ticket()?,
            };
            match queue.steal() {
                Steal::Success(item) => {
                    // A pruned item released the ticket; keep claiming
                    // (back through the gate) rather than handing the
                    // worker a no-op.
                    if let Some(claimed) = admit(item, held) {
                        return Some(claimed);
                    }
                }
                Steal::Retry => ticket = Some(held),
                Steal::Empty => {
                    ticket = Some(held);
                    break;
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pinned_deletes_queue_hands_out_once_each_item_that_workers_push_at_the_same_time() {
        let queue = PinnedDeletesQueue::new(PINNED_DELETES_QUEUE_PARTS);

        std::thread::scope(|scope| {
            for worker in 0..4 {
                let queue = &queue;
                scope.spawn(move || {
                    dispatch::worker::WORKER_IDX.set(worker * 7);
                    for item in 0..500 {
                        queue.push(worker * 1000 + item);
                    }
                });
            }
        });
        let mut claimed = Vec::new();
        while !queue.is_empty() {
            if let Steal::Success(item) = queue.steal() {
                claimed.push(item);
            }
        }

        claimed.sort_unstable();
        let pushed: Vec<usize> = (0..4)
            .flat_map(|worker| (0..500).map(move |item| worker * 1000 + item))
            .collect();
        assert_eq!(claimed, pushed);
        assert!(matches!(queue.steal(), Steal::Empty));
    }

    #[test]
    fn a_filled_queue_hands_out_its_items_in_the_order_it_was_filled_in() {
        let queue = FilledQueue::new(vec![7, 3, 5]);

        let claimed: Vec<usize> = std::iter::from_fn(|| queue.steal().success()).collect();

        assert_eq!(claimed, vec![7, 3, 5]);
        assert!(queue.is_empty());
    }

    #[test]
    fn a_filled_queue_hands_out_once_each_item_that_workers_claim_at_the_same_time() {
        let queue = FilledQueue::new((0..2000).collect());

        let mut claimed: Vec<usize> = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..4)
                .map(|_| scope.spawn(|| std::iter::from_fn(|| queue.steal().success()).collect()))
                .collect();
            let claimed_by_each = workers.into_iter().map(|worker| worker.join().unwrap());
            claimed_by_each
                .flat_map(|claimed: Vec<usize>| claimed)
                .collect()
        });

        claimed.sort_unstable();
        assert_eq!(claimed, (0..2000).collect::<Vec<usize>>());
    }
}
