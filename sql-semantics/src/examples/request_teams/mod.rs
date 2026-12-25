//! Requests with the team that owns their service, which is in another table. The rows of
//! both tables go to the worker of their key, and each worker joins those it gets.

pub mod answer_plan;
#[cfg(verus_only)]
pub mod join_pairs;
pub mod join_requests;
pub mod keyed_rows;
pub mod match_rows;
#[cfg(verus_only)]
#[verus::trusted]
pub mod pivot_plan;
pub mod split_by_key;
pub mod split_on_all_workers;
