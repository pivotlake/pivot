//! What SQL means: which rows each operator of a plan returns.
//!
//! This never runs and is as simple as possible, so that a person can check it by
//! reading. Verus cannot tell whether it matches SQL.

#[cfg(verus_only)]
#[verus::trusted]
pub mod expression;
#[cfg(verus_only)]
#[verus::trusted]
pub mod operator;
#[cfg_attr(verus_only, verus::trusted)]
pub mod value;
