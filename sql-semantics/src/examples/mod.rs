//! Whole queries written against the interfaces, and the operators that they are built from.
//!
//! - [`answer_plan`] returns the rows that pass some conditions, in two ways: with pivot's scan,
//!   and with an operator that decides itself what to read. It has the proof that both chains
//!   return the rows of the plan that pivot makes for the query.
//! - [`log_counts`] counts rows in groups, and [`latency_over_time`] sums up a column for each
//!   bucket of time.
//! - [`top_services`] returns the largest groups in order, and [`slowest_requests`] the first rows
//!   in order.
//! - [`document_rows`] reads values at a path of a variant.
//! - [`request_teams`] joins two tables.
//! - [`read_pages`] decodes the pages of a table in place of pivot's decoder, also those of
//!   variants.
//! - [`many_at_once`] has loops that work on several values at once.

pub mod answer_plan;
pub mod carry_info;
pub mod document_rows;
pub mod filter_columns_first;
pub mod filter_query;
pub mod hash_index;
pub mod integer_equals;
pub mod keep_rows;
pub mod key_counts;
pub mod latency_over_time;
pub mod locate_rows;
pub mod log_counts;
pub mod many_at_once;
pub mod number_sources;
#[cfg(verus_only)]
pub mod partial_results;
pub mod passing_rows;
pub mod pending_reads;
#[cfg(verus_only)]
#[verus::trusted]
pub mod pivot_plan;
pub mod query_definition;
pub mod read_pages;
pub mod request_teams;
pub mod return_rows;
pub mod scan_table;
pub mod slowest_requests;
pub mod sorted_page;
pub mod split_rows;
pub mod time_range;
pub mod top_services;
pub mod unnest_lists;
