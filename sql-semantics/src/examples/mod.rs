//! Code written against the interfaces, to try them out: a query whose operator
//! decides itself what to read, wrappers that carry info past any step, and a scan
//! that uses them to return rows to the worker that read them.

pub mod carry_info;
pub mod filter_columns_first;
pub mod filter_query;
#[cfg_attr(verus_only, verus::trusted)]
pub mod integer_equals;
pub mod passing_rows;
pub mod return_rows;
pub mod split_rows;
