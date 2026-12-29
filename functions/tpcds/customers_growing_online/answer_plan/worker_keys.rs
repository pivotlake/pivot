//! Which worker has a customer, and where that worker keeps what it has for the customer: the
//! key of the customer divided by the number of workers gives the place, and what is left over
//! gives the worker.

use vstd::arithmetic::div_mod::lemma_fundamental_div_mod;
use vstd::prelude::*;

verus! {

/// How many places a worker can have. Each worker has its own.
pub const MAX_PLACE_COUNT: usize = 0x100_0000;

/// Whether the customer with `key` is one of `worker`.
pub open spec fn is_key_of(key: int, worker: int, worker_count: int) -> bool {
    0 <= key && key % worker_count == worker
}

/// Two customers of one worker with the same place are the same customer.
pub proof fn keys_of_a_worker_differ(key: int, other: int, worker_count: int)
    requires
        worker_count > 0,
        key % worker_count == other % worker_count,
        key / worker_count == other / worker_count,
    ensures
        key == other,
{
    lemma_fundamental_div_mod(key, worker_count);
    lemma_fundamental_div_mod(other, worker_count);
}

/// The worker that has the customer with `key`.
#[inline(always)]
pub fn find_worker(key: u32, worker_count: usize) -> (worker: usize)
    requires
        worker_count > 0,
    ensures
        worker == key as int % worker_count as int,
        worker < worker_count,
{
    (key as u64 % worker_count as u64) as usize
}

/// The place that this worker has for the customer with `key`.
#[inline(always)]
pub fn find_place(key: u32, worker_count: usize) -> (place: usize)
    requires
        worker_count > 0,
    ensures
        place == key as int / worker_count as int,
{
    (key as u64 / worker_count as u64) as usize
}

} // verus!
