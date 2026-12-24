//! What the steps of a query plan mean, written for the Verus verifier.
//!
//! Every function in `value`, `expression` and `operator` is a definition: it
//! says which rows a step returns, never runs, and is as simple as possible so
//! that a person can check it by reading. An operator is correct when Verus
//! proves that it returns the rows these definitions give.
//!
//! Verus cannot tell whether a definition matches SQL. These modules are
//! therefore marked as trusted: a proof is only worth as much as they are
//! right. `properties` is not trusted. It proves facts that must hold if the
//! definitions are right.
//!
//! Check everything with:
//!
//! ```sh
//! verus --crate-type=lib --no-cheating sql-semantics/src/lib.rs
//! ```

#[verus::trusted]
pub mod expression;
#[verus::trusted]
pub mod operator;
#[verus::trusted]
pub mod value;

mod properties;
