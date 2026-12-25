//! The services that wrote the most log rows in a range of time:
//!
//! ```sql
//! SELECT service, count(*) AS c FROM logs WHERE time >= $1 AND time < $2
//! GROUP BY service ORDER BY c DESC, service LIMIT $3 OFFSET $4
//! ```

pub mod answer_plan;
#[cfg(verus_only)]
#[verus::trusted]
pub mod pivot_plan;
pub mod show_top_services;
pub mod sort_counts;
