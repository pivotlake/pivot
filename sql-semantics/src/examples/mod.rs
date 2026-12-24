//! Code written against the interfaces: a query whose operator decides itself what to
//! read. [`filter_query`] builds its chain of steps, and has the proof that the chain
//! returns the right rows.

pub mod carry_info;
pub mod filter_columns_first;
pub mod filter_query;
#[cfg_attr(verus_only, verus::trusted)]
pub mod integer_equals;
pub mod locate_rows;
pub mod passing_rows;
pub mod pending_reads;
pub mod return_rows;
pub mod split_rows;
