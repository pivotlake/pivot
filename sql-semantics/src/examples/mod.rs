//! Code written against the interfaces, to try them out: a query whose operator
//! decides itself what to read, and wrappers that carry info past any step.

pub mod carry_info;
pub mod filter_columns_first;
pub mod filter_query;
#[cfg_attr(verus_only, verus::trusted)]
pub mod integer_equals;
pub mod passing_rows;
pub mod split_rows;
