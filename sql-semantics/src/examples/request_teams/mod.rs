//! Requests with the team that owns their service, which is in another table. The services are
//! collected into tables first. Then each request is looked up in the one that can have its
//! service, so no worker keeps requests in memory.

pub mod answer_plan;
pub mod collect_on_all_workers;
pub mod collect_services;
pub mod find_teams;
#[cfg(verus_only)]
pub mod join_pairs;
pub mod keep_requests;
pub mod keyed_rows;
pub mod match_rows;
#[cfg(verus_only)]
#[verus::trusted]
pub mod pivot_plan;
pub mod skip_requests;
pub mod split_by_key;
pub mod split_on_all_workers;
