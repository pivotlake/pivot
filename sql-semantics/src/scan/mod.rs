//! How a chain reads the rows of a table, and what pivot promises about it.
//!
//! - `parquet_table` says which rows a table has, and which of them pivot's own scan returns.
//!   `predicate` tells a scan which rows it may leave out, and `row_group_filter` which row
//!   groups while the query runs.
//! - `table_reads` says what a request for rows of a table asks for, and `request_injector`
//!   where an operator sends one.
//! - `scan_operators` has the operators that turn what comes back into batches.
//! - `stored_pages` is for an operator that decodes the pages itself. `page_encoding` says what
//!   their bytes mean, and `delta_encoding` the same for those that have the differences between
//!   their numbers. `decoding` reads them. `numbers_in_place` is for numbers that a page already
//!   has in the form that they have in memory, and that do not have to be read.
//! - `stored_variants` is the same for the columns that a variant is stored in, and
//!   `variant_encoding` says what the bytes of a variant mean.

pub mod decoding;
#[cfg_attr(verus_only, verus::trusted)]
pub mod delta_encoding;
#[cfg_attr(verus_only, verus::trusted)]
pub mod numbers_in_place;
#[cfg_attr(verus_only, verus::trusted)]
pub mod page_encoding;
#[cfg_attr(verus_only, verus::trusted)]
pub mod parquet_table;
#[cfg_attr(verus_only, verus::trusted)]
pub mod predicate;
#[cfg_attr(verus_only, verus::trusted)]
pub mod request_injector;
#[cfg_attr(verus_only, verus::trusted)]
pub mod row_group_filter;
#[cfg_attr(verus_only, verus::trusted)]
pub mod scan_operators;
#[cfg_attr(verus_only, verus::trusted)]
pub mod stored_pages;
#[cfg_attr(verus_only, verus::trusted)]
pub mod stored_variants;
#[cfg_attr(verus_only, verus::trusted)]
pub mod table_reads;
#[cfg_attr(verus_only, verus::trusted)]
pub mod variant_encoding;
