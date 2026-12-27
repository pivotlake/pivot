//! How many log rows each service wrote in a range of time:
//!
//! ```sql
//! SELECT service, count(*) FROM logs WHERE time >= $1 AND time < $2 GROUP BY service
//! ```

pub mod answer_plan;
pub mod count_on_all_workers;
pub mod count_services;
pub mod count_table;
#[cfg(verus_only)]
#[verus::trusted]
pub mod pivot_plan;
pub mod service_counts;
