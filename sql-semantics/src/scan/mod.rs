//! How a chain reads the rows of a table, and what pivot promises about it.
//!
//! - `table_reads` says what a request for rows of a table asks for, and
//!   `request_injector` where an operator sends one.
//! - `scan_operators` says what pivot promises about a scan, from the requests to the
//!   batches. `parquet_scan` is the code behind it, for a Parquet table.
//! - `scan_condition` tells a scan which rows it may leave out.

#[cfg(not(verus_only))]
pub mod parquet_scan;
#[cfg_attr(verus_only, verus::trusted)]
pub mod request_injector;
#[cfg_attr(verus_only, verus::trusted)]
pub mod scan_condition;
#[cfg_attr(verus_only, verus::trusted)]
pub mod scan_operators;
#[cfg_attr(verus_only, verus::trusted)]
pub mod table_reads;
