//! What the steps of a query plan mean, and operators proved to do just that,
//! written for the Verus verifier.
//!
//! The trusted modules have to be right, because every proof builds on them:
//!
//! - `value`, `expression` and `operator` define which rows each step of a plan
//!   returns. They never run and are as simple as possible, so that a person can
//!   check them by reading. Verus cannot tell whether they match SQL.
//! - `verified_operator` is the interface of an operator, and what it has to prove.
//!   It knows nothing about tables.
//! - `batch` and `table_reads` say what pivot promises about its own code: what
//!   the functions on a batch do, and what comes back for a request sent into the
//!   injector.
//! - `verified_query` is what has to be proved about a whole query: that what all
//!   workers send together is the answer.
//! - `step` is the interface of a step that can be wrapped, and what a wrapper
//!   has to prove.
//!
//! The rest is not trusted. `properties` proves facts that must hold if the
//! definitions are right, `row_bags` has facts that operator proofs share, and
//! `examples` has a query and wrappers written against the interfaces.
//!
//! Check everything with:
//!
//! ```sh
//! verus --crate-type=lib --no-cheating sql-semantics/src/lib.rs
//! ```

#[verus::trusted]
pub mod batch;
#[verus::trusted]
pub mod expression;
#[verus::trusted]
pub mod operator;
#[verus::trusted]
pub mod step;
#[verus::trusted]
pub mod table_reads;
#[verus::trusted]
pub mod value;
#[verus::trusted]
pub mod verified_operator;
#[verus::trusted]
pub mod verified_query;

pub mod examples;
mod properties;
pub mod row_bags;
