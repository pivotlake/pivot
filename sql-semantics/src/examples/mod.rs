//! Code written against the interfaces, to try them out: two operators for the
//! same definition, one of which decides itself what to read, and wrappers that
//! carry info past any step.

pub mod carry_info;
pub mod filter;
pub mod filter_columns_first;
#[verus::trusted]
pub mod integer_equals;
pub mod split_rows;
