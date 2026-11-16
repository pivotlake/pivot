//! Work-stealing pool of free buffer indices.
//!
//! Each `MemoryContext` owns one or two [`FreePool`]s (one for
//! zeroed buffers, one for dirty). A pool offers three tiers of pop, from
//! cheapest to most expensive:
//!
//! 1. local LIFO deque (no contention, hot in cache),
//! 2. per-worker injector (picks up indices returned by *other* workers), and
//! 3. work-stealing from same-node sibling workers' deques.
//!
//! Pools belonging to the same `MemoryContextFactory` batch share one global
//! injector array (so a buffer released *anywhere* can be routed back), but
//! [`pop`](FreePool::pop) consults only the worker's own NUMA node: acquiring
//! a slot is what places memory, so it stays node-local (see [`RingLayout`])
//! unless the caller names another node.
//!
//! A worker that has to write into another node's memory names that node
//! with [`pop_from_node`](FreePool::pop_from_node), which takes from the
//! deques and injectors of that node's workers.
//!
//! On push, the index is routed to its *home worker*
//! ([`RingLayout::home_worker`](super::RingLayout::home_worker), always a
//! worker on the slot's own node). Pushing from the home worker hits the local
//! deque; pushing from any other worker (any node) hits the home worker's
//! injector.

use crate::memory::RingLayout;
use crate::worker::WORKER_IDX;
use crossbeam_deque::{Injector, Steal, Stealer, Worker};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};

/// Builds a coordinated set of [`FreePool`]s — one per worker — that share
/// a global injector array and per-node stealer lists.
///
/// Each factory holds Arc clones of the shared state; calling
/// [`create_pool`](Self::create_pool) on the calling worker thread registers
/// that worker's stealer and waits on the barrier until every worker has
/// registered its own, so every pool sees the final stealer lists.
pub struct PoolFactory {
    /// Per node, the stealers of the node's workers that have created their
    /// pool so far. Every pool copies these once they are complete.
    stealers_by_node: Arc<[Mutex<Vec<Stealer<usize>>>]>,
    /// One injector per worker across all nodes, indexed by global worker index.
    injectors: Arc<Vec<Injector<usize>>>,
    /// How many indices each node's pools hold, indexed by node.
    node_free_counts: Arc<[AtomicUsize]>,
    /// The node of the worker this factory is for.
    node: usize,
    /// Registration barrier, shared by the workers of every node.
    barrier: Arc<Barrier>,
    layout: RingLayout,
}

impl PoolFactory {
    /// Returns one factory per worker (global worker order), sharing a global
    /// injector array, a stealer registry per node and one registration
    /// barrier. Pass one factory to each worker.
    pub fn create_for_layout(layout: RingLayout) -> Vec<PoolFactory> {
        let topology = layout.topology();
        let injectors: Arc<Vec<_>> = Arc::new(
            (0..topology.total_workers())
                .map(|_| Injector::new())
                .collect(),
        );
        let stealers_by_node: Arc<[Mutex<Vec<Stealer<usize>>>]> = (0..topology.node_count)
            .map(|_| Mutex::new(Vec::new()))
            .collect();
        let barrier = Arc::new(Barrier::new(topology.total_workers()));
        let node_free_counts: Arc<[AtomicUsize]> = (0..topology.node_count)
            .map(|_| AtomicUsize::new(0))
            .collect();
        (0..topology.total_workers())
            .map(|worker| {
                let node = topology.node_of_worker(worker);
                Self {
                    stealers_by_node: stealers_by_node.clone(),
                    injectors: injectors.clone(),
                    node_free_counts: node_free_counts.clone(),
                    node,
                    barrier: barrier.clone(),
                    layout,
                }
            })
            .collect()
    }

    /// Register this worker's local deque and return its [`FreePool`].
    ///
    /// Blocks on the barrier until the factory of every worker, on every
    /// node, has also called `create_pool`, so the pool's copy of each node's
    /// stealers is complete.
    pub fn create_pool(&self) -> FreePool {
        let local = Worker::new_lifo();
        self.stealers_by_node[self.node]
            .lock()
            .unwrap()
            .push(local.stealer());
        self.barrier.wait();
        let stealers_by_node = self
            .stealers_by_node
            .iter()
            .map(|node_stealers| node_stealers.lock().unwrap().clone())
            .collect();
        FreePool {
            worker: local,
            stealers_by_node,
            injectors: self.injectors.clone(),
            node_free_counts: self.node_free_counts.clone(),
            node: self.node,
            last_stealer_idx: AtomicUsize::new(0),
            layout: self.layout,
        }
    }
}

/// One worker's view of the free pool. It holds a private LIFO deque, the
/// stealer handles of every worker, and the shared per-worker injector array.
pub struct FreePool {
    worker: Worker<usize>,
    /// Per node, the stealers of the node's workers: this pool's own copy,
    /// taken once every worker had created its pool, so that reading it takes
    /// no lock. [`pop`](Self::pop) steals through those of this worker's
    /// node, and [`pop_from_node`](Self::pop_from_node) through another
    /// node's.
    stealers_by_node: Vec<Vec<Stealer<usize>>>,
    injectors: Arc<Vec<Injector<usize>>>,
    /// How many indices each node's pools hold, indexed by node and shared by
    /// every pool of the set. An index joins a node's count when it is pushed
    /// and leaves it when it is popped; stealing moves an index between the
    /// deques of one node, so the count stays. Kept as one number per node so
    /// that asking how full the node's pools are reads one line instead of the
    /// head of every sibling's deque and injector, lines those siblings write
    /// on every push and pop.
    node_free_counts: Arc<[AtomicUsize]>,
    /// The node of the worker that owns this pool, whose count its pops come
    /// off.
    node: usize,
    last_stealer_idx: AtomicUsize,
    layout: RingLayout,
}

impl FreePool {
    /// Try to obtain a free buffer index.
    ///
    /// 1. Pop from the local LIFO deque (cheapest – no contention).
    /// 2. Drain the per-worker injector (buffers returned by other threads).
    /// 3. If `steal`, steal from another worker's deque (round-robin from `last_stealer_idx`).
    /// 4. If `steal`, take from a node sibling's injector.
    ///
    /// Callers pass `steal=false` for opportunistic background work (e.g. idle-time
    /// dirty-buffer cleanup) so they don't pull buffers off peer workers that may
    /// want them. Real allocation paths pass `steal=true`.
    ///
    /// Returns `None` only when every consulted source is empty.
    pub fn pop(&self, steal: bool) -> Option<usize> {
        let idx = self.pop_from_deques(steal);
        if idx.is_some() {
            self.node_free_counts[self.node].fetch_sub(1, Ordering::Relaxed);
        }
        idx
    }

    /// `pop` without the count. Every source consulted here belongs to this
    /// worker's node: its own deque and injector, and its node siblings'
    /// deques and injectors.
    fn pop_from_deques(&self, steal: bool) -> Option<usize> {
        if let Some(idx) = self.worker.pop() {
            return Some(idx);
        }

        // The `is_empty` pre-checks below (injector and stealers) keep the
        // all-empty scan to plain loads: `steal()` pins a crossbeam epoch and
        // CASes even when it finds nothing, which idle workers would otherwise
        // pay on every wakeup.
        let own_injector = &self.injectors[WORKER_IDX.get()];
        while !own_injector.is_empty() {
            match own_injector.steal() {
                Steal::Success(idx) => return Some(idx),
                Steal::Retry => continue,
                Steal::Empty => break,
            }
        }

        if !steal {
            return None;
        }

        if let Some(idx) = self.steal_from_deques(&self.stealers_by_node[self.node]) {
            return Some(idx);
        }

        // A slot released by a worker other than its home worker waits in the
        // home worker's injector, which that worker empties only when it pops
        // itself. While it is parked or busy the slot is free but out of
        // reach, so a worker that found nothing else takes from its siblings'
        // injectors too, before it goes on to evict.
        self.steal_from_injectors(self.layout.topology().node_siblings(WORKER_IDX.get()))
    }

    /// Takes a free index of `node`, a node other than this worker's, from
    /// the pools of that node's workers: from their deques, and from their
    /// injectors, where a slot released by a worker that is not its home
    /// worker waits. `None` when that node has none free.
    ///
    /// This is how a worker gets a slot to write another node's memory. It
    /// is one steal for a whole slot, from a deque or an injector that its
    /// owner's node siblings take from in the same way.
    pub fn pop_from_node(&self, node: usize) -> Option<usize> {
        debug_assert_ne!(node, self.node, "a worker pops its own node's slots");
        let topology = self.layout.topology();
        let idx = self
            .steal_from_deques(&self.stealers_by_node[node])
            .or_else(|| {
                self.steal_from_injectors(topology.node_siblings(node * topology.workers_per_node))
            })?;
        self.node_free_counts[node].fetch_sub(1, Ordering::Relaxed);
        Some(idx)
    }

    /// Steals an index from one of the deques behind `stealers`, starting at
    /// a different one each call.
    fn steal_from_deques(&self, stealers: &[Stealer<usize>]) -> Option<usize> {
        let start = self.last_stealer_idx.fetch_add(1, Ordering::Relaxed);
        for i in 0..stealers.len() {
            let stealer = &stealers[(start + i) % stealers.len()];
            // Retry on a benign CAS collision rather than treating it as empty:
            // a spurious `None` here sends the caller to eviction while free
            // slots exist.
            while !stealer.is_empty() {
                match stealer.steal() {
                    Steal::Success(idx) => return Some(idx),
                    Steal::Retry => continue,
                    Steal::Empty => break,
                }
            }
        }
        None
    }

    /// Takes an index from the injector of one of `workers`.
    fn steal_from_injectors(&self, workers: std::ops::Range<usize>) -> Option<usize> {
        for worker in workers {
            let injector = &self.injectors[worker];
            while !injector.is_empty() {
                match injector.steal() {
                    Steal::Success(idx) => return Some(idx),
                    Steal::Retry => continue,
                    Steal::Empty => break,
                }
            }
        }
        None
    }

    /// How many free indices this worker's node holds right now, across every
    /// same-node deque and the injectors of the node's workers. Peers keep
    /// popping and pushing while this is read, so the answer describes the
    /// pool at the instant it was read, which is all a memory-pressure check
    /// needs.
    pub fn free_slots(&self) -> usize {
        self.node_free_counts[self.node].load(Ordering::Relaxed)
    }

    /// Return a buffer index. If this worker is `idx`'s home worker, the index
    /// lands in the local deque; otherwise it lands in the home worker's
    /// injector, where the home worker can pick it up on its next `pop`. The
    /// home worker is always on the slot's own node, so a buffer released on
    /// another node finds its way back without the releaser ever *acquiring*
    /// remote memory, and the index is counted for the slot's node, not the
    /// releaser's.
    pub(crate) fn push(&self, idx: usize) {
        let home_worker = self.layout.home_worker(idx);
        let topology = self.layout.topology();
        self.node_free_counts[topology.node_of_worker(home_worker)].fetch_add(1, Ordering::Relaxed);
        if WORKER_IDX.get() == home_worker {
            self.worker.push(idx)
        } else {
            self.injectors[home_worker].push(idx);
        }
    }
}

#[cfg(test)]
mod tests {
    //! Tests at the [`FreePool`] / [`PoolFactory`] level: routing within a
    //! single pool, cross-worker routing through the shared injectors, and
    //! work-stealing from sibling deques and injectors.
    //!
    //! Anything that mixes a *zeroed* and a *dirty* pool — preference,
    //! fallback — lives in [`crate::memory::context`]'s tests instead, because
    //! that pairing is a `MemoryContext` concept, not a `FreePool` one.

    use super::*;
    use crate::worker::NUM_WORKERS;

    /// Build `count` `FreePool`s wired to a shared injector array and stealer
    /// list, without the registration barrier (so a test thread can hold every
    /// pool at once). Returns the pools in worker-index order.
    fn build_pools(count: usize) -> Vec<FreePool> {
        let injectors: Arc<Vec<_>> = Arc::new((0..count).map(|_| Injector::new()).collect());
        let workers: Vec<Worker<usize>> = (0..count).map(|_| Worker::new_lifo()).collect();
        let stealers: Vec<_> = workers.iter().map(|w| w.stealer()).collect();
        let node_free_counts: Arc<[AtomicUsize]> = std::iter::once(AtomicUsize::new(0)).collect();
        workers
            .into_iter()
            .map(|w| FreePool {
                worker: w,
                stealers_by_node: vec![stealers.clone()],
                injectors: injectors.clone(),
                node_free_counts: node_free_counts.clone(),
                node: 0,
                last_stealer_idx: AtomicUsize::new(0),
                layout: RingLayout::single_node(count, 128),
            })
            .collect()
    }

    /// Configure this thread to act as worker `idx` of `count`.
    fn act_as_worker(idx: usize, count: usize) {
        WORKER_IDX.set(idx);
        NUM_WORKERS.set(count);
    }

    #[test]
    fn empty_pool_returns_none() {
        // Setup
        act_as_worker(0, 1);
        let pool = build_pools(1).pop().unwrap();

        // Execute
        let popped = pool.pop(true);

        // Assert
        assert_eq!(popped, None);
    }

    #[test]
    fn local_push_returns_via_local_deque() {
        // Setup: home-worker push goes to the local LIFO deque.
        act_as_worker(0, 1);
        let pool = build_pools(1).pop().unwrap();

        // Execute
        pool.push(0);
        let popped = pool.pop(true);

        // Assert
        assert_eq!(popped, Some(0));
    }

    #[test]
    fn local_deque_is_lifo() {
        // Setup
        act_as_worker(0, 1);
        let pool = build_pools(1).pop().unwrap();

        // Execute
        pool.push(0);
        pool.push(1);
        let order = [pool.pop(true), pool.pop(true), pool.pop(true)];

        // Assert: last in, first out — cache-friendly reuse.
        assert_eq!(order, [Some(1), Some(0), None]);
    }

    #[test]
    fn cross_worker_push_routes_through_home_injector() {
        // Setup: two pools sharing injectors; this thread is worker 0.
        act_as_worker(0, 2);
        let mut pools = build_pools(2).into_iter();
        let pool0 = pools.next().unwrap();
        let pool1 = pools.next().unwrap();

        // Execute: from worker 0, push idx 1 (home worker = 1).
        pool0.push(1);

        // Assert: pool0's local deque stays empty; pool1 picks it up via its
        // own injector slot (worker 1 popping while acting as worker 1).
        act_as_worker(1, 2);
        assert_eq!(pool1.pop(true), Some(1));
    }

    #[test]
    fn pop_steals_from_sibling_when_local_and_injector_empty() {
        // Setup: pool1 has an index in its local deque; pool0 is empty.
        act_as_worker(0, 2);
        let mut pools = build_pools(2).into_iter();
        let pool0 = pools.next().unwrap();
        let pool1 = pools.next().unwrap();
        act_as_worker(1, 2);
        pool1.push(1);
        act_as_worker(0, 2);

        // Execute
        let popped = pool0.pop(true);

        // Assert: pool0 steals from pool1's deque.
        assert_eq!(popped, Some(1));
    }

    #[test]
    fn pop_takes_from_a_siblings_injector_when_nothing_else_is_free() {
        // Slot 0's home is worker 0; released by worker 1, it waits in worker
        // 0's injector.
        let pools = build_pools(2);
        act_as_worker(1, 2);
        pools[1].push(0);

        let popped_by_the_releaser = pools[1].pop(true);

        assert_eq!(popped_by_the_releaser, Some(0));
    }

    /// One pool per worker of a 2-node topology with 1 worker per node and 2
    /// slots per node (built via the factory so stealer lists are per node).
    /// Creating a pool waits until every worker has created its own, so each
    /// is created on a thread of its own.
    fn build_two_node_pools() -> Vec<FreePool> {
        let layout = RingLayout::new(
            crate::numa::Topology {
                workers_per_node: 1,
                node_count: 2,
            },
            2,
        );
        let creators: Vec<_> = PoolFactory::create_for_layout(layout)
            .into_iter()
            .map(|factory| std::thread::spawn(move || factory.create_pool()))
            .collect();
        creators
            .into_iter()
            .map(|creator| creator.join().unwrap())
            .collect()
    }

    #[test]
    fn a_slot_released_on_another_node_routes_back_to_its_home_worker() {
        let pools = build_two_node_pools();

        // Slot 2 lives in node 1's region; released from node 0's worker it
        // must land with node 1's worker, not the releaser.
        act_as_worker(0, 2);
        pools[0].push(2);

        act_as_worker(1, 2);
        assert_eq!(pools[1].pop(false), Some(2));
    }

    #[test]
    fn a_worker_never_steals_a_free_slot_from_another_node() {
        let pools = build_two_node_pools();
        act_as_worker(1, 2);
        pools[1].push(3);

        act_as_worker(0, 2);

        assert_eq!(pools[0].pop(true), None);
    }

    #[test]
    fn a_worker_takes_a_free_slot_of_another_node_when_it_names_that_node() {
        let pools = build_two_node_pools();
        act_as_worker(1, 2);
        pools[1].push(3);

        act_as_worker(0, 2);
        let taken = [pools[0].pop_from_node(1), pools[0].pop_from_node(1)];

        assert_eq!(taken, [Some(3), None]);
    }

    #[test]
    fn a_slot_of_another_node_is_taken_from_its_home_workers_injector() {
        // Slot 2's home is worker 1; released by worker 0, it waits in worker
        // 1's injector.
        let pools = build_two_node_pools();
        act_as_worker(0, 2);
        pools[0].push(2);

        let taken = pools[0].pop_from_node(1);

        assert_eq!(taken, Some(2));
    }

    #[test]
    fn contended_steals_still_drain_every_available_slot() {
        // Two thieves race to steal from worker 0's deque, which always holds
        // enough for both; a lost steal race must be retried, not reported as
        // an empty pool.
        const ROUNDS: usize = 500;
        let mut pools = build_pools(3).into_iter();
        let pool0 = pools.next().unwrap();
        let barrier = Arc::new(Barrier::new(3));
        let thieves: Vec<_> = pools
            .zip(1..)
            .map(|(pool, worker)| {
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    act_as_worker(worker, 3);
                    let mut got = 0;
                    for _ in 0..ROUNDS {
                        barrier.wait();
                        got += pool.pop(true).is_some() as usize;
                        barrier.wait();
                    }
                    got
                })
            })
            .collect();

        act_as_worker(0, 3);
        for _ in 0..ROUNDS {
            pool0.push(0);
            pool0.push(1);
            barrier.wait();
            barrier.wait();
        }

        let total: usize = thieves.into_iter().map(|t| t.join().unwrap()).sum();
        assert_eq!(total, 2 * ROUNDS, "every pop had a slot available for it");
    }

    #[test]
    fn create_pool_via_factory_for_single_worker() {
        // Setup: exercise the factory's barrier path (1-worker barrier returns
        // immediately, so we can do this on a single thread).
        act_as_worker(0, 1);
        let factory = PoolFactory::create_for_layout(RingLayout::single_node(1, 128))
            .pop()
            .unwrap();
        let pool = factory.create_pool();

        // Execute
        pool.push(7);
        let popped = pool.pop(true);

        // Assert
        assert_eq!(popped, Some(7));
    }

    #[test]
    fn free_slots_follows_pushes_and_pops() {
        act_as_worker(0, 1);
        let pool = build_pools(1).pop().unwrap();

        pool.push(0);
        pool.push(1);
        let after_two_pushes = pool.free_slots();
        pool.pop(true);
        let after_a_pop = pool.free_slots();
        pool.pop(true);
        pool.pop(true);
        let after_draining = pool.free_slots();

        assert_eq!([after_two_pushes, after_a_pop, after_draining], [2, 1, 0]);
    }

    #[test]
    fn a_slot_released_on_another_node_counts_for_its_own_node() {
        let pools = build_two_node_pools();

        // Slot 2 lives in node 1's region; released from node 0's worker.
        act_as_worker(0, 2);
        pools[0].push(2);
        let on_releasing_node = pools[0].free_slots();
        act_as_worker(1, 2);
        let on_home_node = pools[1].free_slots();

        assert_eq!([on_releasing_node, on_home_node], [0, 1]);
    }
}
