//! What a chain of operators is built with, and what pivot promises about it.
//!
//! - `batch` says what the functions on a batch do. `arrow_batch` is the code behind
//!   it, for Arrow batches.
//! - `verified_operator` is the interface of an operator.
//! - `chain` says what pivot promises about running a chain of operators on several
//!   workers: which worker runs which operator, and where the items in the channels
//!   between two operators go. `run_on_dispatch` is the code behind it.

#[cfg(not(verus_only))]
mod arrow_batch;
#[cfg_attr(verus_only, verus::trusted)]
pub mod batch;
#[cfg_attr(verus_only, verus::trusted)]
pub mod chain;
#[cfg(not(verus_only))]
pub mod run_on_dispatch;
#[cfg_attr(verus_only, verus::trusted)]
pub mod verified_operator;
