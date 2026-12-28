//! Whole queries written against the interfaces, and the operators that they are built from.
//!
//! - [`answer_plan`] returns the rows that pass some conditions, in two ways: with pivot's scan,
//!   and with an operator that decides itself what to read. It has the proof that both chains
//!   return the rows of the plan that pivot makes for the query.

pub mod answer_plan;
pub mod carry_info;
pub mod filter_columns_first;
pub mod filter_query;
pub mod integer_equals;
pub mod keep_rows;
pub mod locate_rows;
pub mod number_sources;
#[cfg(verus_only)]
pub mod partial_results;
pub mod passing_rows;
pub mod pending_reads;
#[cfg(verus_only)]
#[verus::trusted]
pub mod pivot_plan;
pub mod query_definition;
pub mod return_rows;
pub mod scan_table;
pub mod unnest_lists;
