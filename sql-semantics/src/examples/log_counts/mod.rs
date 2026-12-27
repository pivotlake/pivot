//! How many log rows each service wrote in a range of time:
//!
//! ```sql
//! SELECT service, count(*) FROM logs WHERE time >= $1 AND time < $2 GROUP BY service
//! ```

pub mod answer_plan;
pub mod keep_services;
#[cfg(verus_only)]
pub mod log_rows;
#[cfg(verus_only)]
#[verus::trusted]
pub mod pivot_plan;
