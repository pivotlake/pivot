//! Two operators for the same definition, to try the interface out: one filters
//! the rows it is given, the other decides itself what to read.

pub mod filter;
pub mod filter_columns_first;
#[verus::trusted]
pub mod integer_equals;
