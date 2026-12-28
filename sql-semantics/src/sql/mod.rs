//! What SQL means: which rows each operator of a plan returns.
//!
//! This never runs and is as simple as possible, so that a person can check it by
//! reading. Verus cannot tell whether it matches SQL. Only the functions in `function`, `float` and
//! `float_order` run: the ones of pivot, and calculations and comparisons with floats.

#[cfg(verus_only)]
#[verus::trusted]
pub mod aggregate;
#[cfg_attr(verus_only, verus::trusted)]
pub mod compare_type;
#[cfg_attr(verus_only, verus::trusted)]
pub mod expression;
#[cfg_attr(verus_only, verus::trusted)]
pub mod float;
#[cfg_attr(verus_only, verus::trusted)]
pub mod float_order;
#[cfg_attr(verus_only, verus::trusted)]
pub mod function;
#[cfg(verus_only)]
#[verus::trusted]
pub mod join;
#[cfg_attr(verus_only, verus::trusted)]
pub mod number;
#[cfg(verus_only)]
#[verus::trusted]
pub mod operator;
#[cfg(verus_only)]
#[verus::trusted]
pub mod order;
#[cfg_attr(verus_only, verus::trusted)]
pub mod text;
#[cfg(verus_only)]
#[verus::trusted]
pub mod time;
#[cfg_attr(verus_only, verus::trusted)]
pub mod value;
#[cfg_attr(verus_only, verus::trusted)]
pub mod variant;
#[cfg(verus_only)]
#[verus::trusted]
pub mod window;
