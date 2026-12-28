//! The slowest requests, slowest first:
//!
//! ```sql
//! SELECT id, latency FROM requests ORDER BY latency DESC, id LIMIT $1 OFFSET $2
//! ```

pub mod answer_plan;
#[cfg(verus_only)]
#[verus::trusted]
pub mod pivot_plan;
