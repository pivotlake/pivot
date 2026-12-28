//! Code written against the interfaces: a query whose operator decides itself what to
//! read. [`answer_plan`] has the proof that its chain returns the rows of the plan that
//! pivot makes for the query.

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
