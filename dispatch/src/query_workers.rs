//! Which workers take a dataflow's shared work.
//!
//! Every dataflow is built on every worker, but while several run at once
//! each is given only some of the workers of every node. A worker that is not
//! one of them takes nothing another worker could take in its place: it
//! claims nothing from a queue the workers share, steals nothing and asks for
//! no read ahead. It still works through what only it can: what is already in
//! its own queues, what other workers send to it by name, and its part of
//! finishing each stage.
//!
//! The first dataflow has every worker. Each one launched after it takes the
//! upper half of the widest range any dataflow holds, and when a dataflow is
//! dropped on every worker its range goes to the dataflow next to it. No
//! range is halved below [`FEWEST_WORKERS_OF_A_DATAFLOW`]: once none can be
//! halved, a new dataflow shares the range that the fewest dataflows hold.
//!
//! A range is of positions within a node, and every node uses the same one,
//! so each node always keeps a worker for every dataflow: stealing and
//! several of the job queues never cross nodes.

use crate::waker::WakerSet;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// The fewest workers of a node a dataflow is given while the node has that
/// many. A stage may keep one worker from receiving from a queue the others
/// share, as a compaction keeps its coordinator from encoding, and such a
/// queue needs another worker of the dataflow to receive from it.
const FEWEST_WORKERS_OF_A_DATAFLOW: usize = 2;

/// The workers of every node that take one dataflow's shared work. Shared by
/// the dataflow's instances on all workers, and given back to the pool when
/// the last of them is dropped.
pub struct QueryWorkers {
    /// The range of positions within a node, as `start << 32 | end`. The
    /// pool holds it too, and stores the new range there when it changes.
    range: Arc<AtomicU64>,
    workers_per_node: usize,
    shares: Arc<WorkerShares>,
}

impl QueryWorkers {
    /// Whether the worker with the global index `worker_idx` takes the
    /// dataflow's shared work.
    pub fn contains_worker(&self, worker_idx: usize) -> bool {
        let position_in_node = (worker_idx % self.workers_per_node) as u64;
        let range = self.range.load(Ordering::Relaxed);
        (range >> 32) <= position_in_node && position_in_node < (range & u64::from(u32::MAX))
    }
}

impl Drop for QueryWorkers {
    fn drop(&mut self) {
        self.shares.release_workers(&self.range);
    }
}

fn pack_range(workers: &Range<usize>) -> u64 {
    (workers.start as u64) << 32 | workers.end as u64
}

/// One range of a node's workers and the dataflows that hold it: one
/// dataflow, unless there are more dataflows than workers in a node.
struct Share {
    workers: Range<usize>,
    /// The range each of those dataflows reads its workers from.
    dataflows: Vec<Arc<AtomicU64>>,
}

impl Share {
    /// Tell the dataflows that hold this share which workers it now is.
    fn publish_workers(&self) {
        for range in &self.dataflows {
            range.store(pack_range(&self.workers), Ordering::Relaxed);
        }
    }
}

/// How a pool's workers are divided between the dataflows running on it.
pub(crate) struct WorkerShares {
    workers_per_node: usize,
    /// Wakes the workers after a change: one that was given a dataflow may be
    /// parked.
    waker_set: WakerSet,
    /// The shares, in worker order. Together they cover every worker of a
    /// node, and there are none while no dataflow holds workers.
    shares: Mutex<Vec<Share>>,
}

impl WorkerShares {
    pub(crate) fn new(workers_per_node: usize, waker_set: WakerSet) -> Arc<Self> {
        Arc::new(Self {
            workers_per_node,
            waker_set,
            shares: Mutex::new(Vec::new()),
        })
    }

    /// Give a dataflow that is about to be launched its workers, taking them
    /// from the dataflow that holds the most.
    pub(crate) fn assign_workers(self: &Arc<Self>) -> Arc<QueryWorkers> {
        let mut shares = self.shares.lock().unwrap();
        let widest = (0..shares.len())
            .max_by_key(|&share| (shares[share].workers.len(), std::cmp::Reverse(share)));
        let (share, workers) = match widest {
            None => (0, 0..self.workers_per_node),
            Some(widest) if shares[widest].workers.len() >= 2 * FEWEST_WORKERS_OF_A_DATAFLOW => {
                let Range { start, end } = shares[widest].workers.clone();
                let middle = start + (end - start).div_ceil(2);
                shares[widest].workers = start..middle;
                shares[widest].publish_workers();
                (widest + 1, middle..end)
            }
            Some(_) => {
                let least_shared = (0..shares.len())
                    .min_by_key(|&share| shares[share].dataflows.len())
                    .expect("there is a share");
                let query_workers = self.create_query_workers(&shares[least_shared].workers);
                shares[least_shared]
                    .dataflows
                    .push(query_workers.range.clone());
                return query_workers;
            }
        };
        let query_workers = self.create_query_workers(&workers);
        shares.insert(
            share,
            Share {
                workers,
                dataflows: vec![query_workers.range.clone()],
            },
        );
        drop(shares);
        self.waker_set.notify_all();
        query_workers
    }

    fn create_query_workers(self: &Arc<Self>, workers: &Range<usize>) -> Arc<QueryWorkers> {
        Arc::new(QueryWorkers {
            range: Arc::new(AtomicU64::new(pack_range(workers))),
            workers_per_node: self.workers_per_node,
            shares: self.clone(),
        })
    }

    /// Take back the workers of a dataflow that every worker has dropped. A
    /// range no dataflow holds any more goes to the narrower of the ranges
    /// next to it.
    fn release_workers(&self, released: &Arc<AtomicU64>) {
        let mut shares = self.shares.lock().unwrap();
        let share = shares
            .iter()
            .position(|share| {
                share
                    .dataflows
                    .iter()
                    .any(|range| Arc::ptr_eq(range, released))
            })
            .expect("a dataflow holds a share until its workers are released");
        shares[share]
            .dataflows
            .retain(|range| !Arc::ptr_eq(range, released));
        if !shares[share].dataflows.is_empty() {
            return;
        }
        let freed = shares.remove(share).workers;
        let before = share.checked_sub(1);
        let after = (share < shares.len()).then_some(share);
        let heir = match (before, after) {
            (Some(before), Some(after)) => {
                if shares[after].workers.len() < shares[before].workers.len() {
                    after
                } else {
                    before
                }
            }
            (Some(before), None) => before,
            (None, Some(after)) => after,
            (None, None) => return,
        };
        if Some(heir) == before {
            shares[heir].workers.end = freed.end;
        } else {
            shares[heir].workers.start = freed.start;
        }
        shares[heir].publish_workers();
        drop(shares);
        self.waker_set.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::waker::WorkerWaker;

    fn shares_of_one_node(workers: usize) -> Arc<WorkerShares> {
        let waker = Arc::new(WorkerWaker::new(workers));
        WorkerShares::new(workers, WakerSet::new(vec![waker], workers))
    }

    fn workers_of(query_workers: &QueryWorkers, worker_count: usize) -> Vec<usize> {
        (0..worker_count)
            .filter(|&worker| query_workers.contains_worker(worker))
            .collect()
    }

    #[test]
    fn the_only_dataflow_has_every_worker() {
        let shares = shares_of_one_node(4);

        let only = shares.assign_workers();

        assert_eq!(workers_of(&only, 4), [0, 1, 2, 3]);
    }

    #[test]
    fn a_new_dataflow_takes_half_of_the_widest_range() {
        let shares = shares_of_one_node(8);
        let first = shares.assign_workers();

        let second = shares.assign_workers();
        let third = shares.assign_workers();

        assert_eq!(workers_of(&first, 8), [0, 1]);
        assert_eq!(workers_of(&third, 8), [2, 3]);
        assert_eq!(workers_of(&second, 8), [4, 5, 6, 7]);
    }

    #[test]
    fn a_dropped_dataflow_gives_its_workers_to_its_neighbour() {
        let shares = shares_of_one_node(8);
        let first = shares.assign_workers();
        let second = shares.assign_workers();

        drop(second);

        assert_eq!(workers_of(&first, 8), [0, 1, 2, 3, 4, 5, 6, 7]);
    }

    #[test]
    fn every_node_gives_a_dataflow_the_same_positions() {
        let waker = Arc::new(WorkerWaker::new(4));
        let shares = WorkerShares::new(4, WakerSet::new(vec![waker.clone(), waker], 4));
        let first = shares.assign_workers();

        let second = shares.assign_workers();

        assert_eq!(workers_of(&first, 8), [0, 1, 4, 5]);
        assert_eq!(workers_of(&second, 8), [2, 3, 6, 7]);
    }

    #[test]
    fn a_dataflow_shares_a_range_once_none_can_be_halved() {
        let shares = shares_of_one_node(4);
        let first = shares.assign_workers();
        let second = shares.assign_workers();

        let third = shares.assign_workers();

        assert_eq!(workers_of(&first, 4), [0, 1]);
        assert_eq!(workers_of(&second, 4), [2, 3]);
        assert_eq!(workers_of(&third, 4), [0, 1]);
    }
}
