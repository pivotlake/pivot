//! The queues a table scan's workers claim from: one filled before any
//! worker claims, one the workers push to as they claim (an [`Injector`]),
//! and the queues of both kinds that the NUMA nodes have in a source of the
//! scan's work.

use super::claims::{PlannedItem, ScanClaim};
use super::scan_queues::{LazyScanQueues, ScanQueues};
use super::speculation::SpeculationTicket;
use crate::types::metadata::QueryRowGroupMetadata;
use crossbeam_deque::{Injector, Steal};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A planned queue per NUMA node.
type NodeQueues<T> = Vec<PrefilledQueue<T>>;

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
pub(super) struct PrefilledQueue<T> {
    items: Box<[T]>,
    next_index: NextItemIndex,
}

/// The index of the item the next claim of a [`PrefilledQueue`] takes, past the
/// last item once every one is claimed: each claim that found none left
/// advanced it too. Every worker at the queue writes it, so it has cache
/// lines to itself.
#[repr(align(128))]
struct NextItemIndex(AtomicUsize);

impl<T> PrefilledQueue<T> {
    pub(super) fn new(items: Vec<T>) -> Self {
        Self {
            items: items.into(),
            next_index: NextItemIndex(AtomicUsize::new(0)),
        }
    }
}

impl<T: Copy> ClaimQueue<T> for PrefilledQueue<T> {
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

/// The queue a scan's workers push to as well as claim from.
impl<T> ClaimQueue<T> for Injector<T> {
    fn is_empty(&self) -> bool {
        Injector::is_empty(self)
    }

    fn steal(&self) -> Steal<T> {
        Injector::steal(self)
    }
}

/// One of the two sources of work a scan plans when it starts: what is
/// expected to be in memory, or what is expected to need a read. It has a
/// planned queue for each NUMA node, and a scan with a data file awaiting
/// deletes has a queue of row groups with pinned deletes for each too.
pub(super) struct SourceQueues {
    /// What the scan queued for each node when it started, in the order the
    /// scan claims it: row groups with no deletes, and data files awaiting
    /// deletes, a data file standing where the first of its row groups does.
    pub(super) planned: NodeQueues<PlannedItem>,
    /// Row groups of a data file whose deletes are at hand, each holding
    /// its data file's deleted rows when one falls in it, pinned while it
    /// waits. Claimed before what is planned, so the pin is short. The
    /// scan's workers push to these queues as well as claim from them.
    ///
    /// One queue for each NUMA node, and none for a scan with no data file
    /// whose deleted positions are still to be read: it queues no such row
    /// group.
    pub(super) row_groups_with_pinned_deletes: Vec<Injector<QueryRowGroupMetadata>>,
}

impl SourceQueues {
    /// How many NUMA nodes the source has queues for.
    pub(super) fn count_nodes(&self) -> usize {
        self.planned.len()
    }

    /// The queue of row groups with pinned deletes of `node`: `None` for a
    /// scan with no data file whose deleted positions are still to be read,
    /// which has no such queue.
    fn find_pinned_deletes_queue(&self, node: usize) -> Option<&Injector<QueryRowGroupMetadata>> {
        let queues = &self.row_groups_with_pinned_deletes;
        (!queues.is_empty()).then(|| &queues[node])
    }

    /// Queue `row_group`, one of a data file whose deletes are at hand, for
    /// the workers of `node`.
    pub(super) fn push_row_group_with_pinned_deletes(
        &self,
        node: usize,
        row_group: QueryRowGroupMetadata,
    ) {
        let queue = self.find_pinned_deletes_queue(node);
        queue
            .expect("a scan that queues a row group with pinned deletes has a queue for them")
            .push(row_group);
    }

    /// Whether `node` has a row group with pinned deletes to claim for now.
    pub(super) fn has_row_groups_with_pinned_deletes_at(&self, node: usize) -> bool {
        let queue = self.find_pinned_deletes_queue(node);
        queue.is_some_and(|queue| !queue.is_empty())
    }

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
        if let Some(pinned_deletes_queue) = self.find_pinned_deletes_queue(node)
            && !pinned_deletes_queue.is_empty()
        {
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
        self.planned[node].is_empty() && !self.has_row_groups_with_pinned_deletes_at(node)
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
    fn a_prefilled_queue_hands_out_its_items_in_the_order_it_was_filled_in() {
        let queue = PrefilledQueue::new(vec![7, 3, 5]);

        let claimed: Vec<usize> = std::iter::from_fn(|| queue.steal().success()).collect();

        assert_eq!(claimed, vec![7, 3, 5]);
        assert!(queue.is_empty());
    }

    #[test]
    fn a_prefilled_queue_hands_out_once_each_item_that_workers_claim_at_the_same_time() {
        let queue = PrefilledQueue::new((0..2000).collect());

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
