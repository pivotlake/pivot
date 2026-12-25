//! How long requests took over time: the sum, the smallest and the largest duration in every
//! bucket of time.
//!
//! ```sql
//! SELECT time_bucket($1, time) AS bucket, sum(duration), min(duration), max(duration)
//! FROM requests WHERE time >= $2 AND time < $3 GROUP BY bucket
//! ```

pub mod answer_plan;
pub mod buckets;
#[cfg(verus_only)]
#[verus::trusted]
pub mod pivot_plan;
pub mod sum_durations;
