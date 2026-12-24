//! Code written against the interfaces, to try them out: an operator that
//! decides itself what to read, and wrappers that carry info past any step.

pub mod carry_info;
pub mod filter_columns_first;
#[verus::trusted]
pub mod integer_equals;
pub mod passing_rows;
pub mod split_rows;
