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
//!   injector. `arrow_batch` is the code behind `batch`, for Arrow batches, and
//!   `request_injector` is the injector.
//! - `verified_query` is what has to be proved about a whole query: that what all
//!   workers send together is the answer.
//! - `step` is the interface of a step of a pipeline, and what a wrapper around one
//!   has to prove.
//! - `chain` says what pivot promises about running a chain of steps on several
//!   workers: which worker runs which step, and where the items in the channels
//!   between two steps go. `run_on_dispatch` is the code behind it.
//! - `scan_steps` says what pivot promises about the steps of a scan.
//!   `parquet_scan` has these steps, for a Parquet table.
//!
//! Verus does not read `arrow_batch`, `request_injector`, `run_on_dispatch` and
//! `parquet_scan`.
//!
//! The rest is not trusted. `properties` proves facts that must hold if the
//! definitions are right, `row_bags` has facts that operator proofs share, and
//! `examples` has a query, wrappers and the setup of a scan written against the
//! interfaces.
//!
//! Check everything with:
//!
//! ```sh
//! verus --crate-type=lib --edition=2024 --no-cheating sql-semantics/src/lib.rs
//! ```
//!
//! A plain Rust build leaves out all definitions and proofs, and the modules and
//! imports only they use are marked `#[cfg(verus_only)]`.

// Without the proofs, the parameters, variables and fields only they use are left
// over, and Verus writes `Pair { left }` out as `Pair { left: left }`.
// It cannot read `if let .. && ..` yet, so those are nested.
#![cfg_attr(
    not(verus_only),
    allow(
        unused_variables,
        dead_code,
        non_shorthand_field_patterns,
        clippy::collapsible_if,
        clippy::too_many_arguments
    )
)]

#[cfg(not(verus_only))]
mod arrow_batch;
#[cfg_attr(verus_only, verus::trusted)]
pub mod batch;
#[cfg_attr(verus_only, verus::trusted)]
pub mod chain;
#[cfg(verus_only)]
#[verus::trusted]
pub mod expression;
#[cfg(verus_only)]
#[verus::trusted]
pub mod operator;
#[cfg(not(verus_only))]
pub mod parquet_scan;
#[cfg(not(verus_only))]
pub mod request_injector;
#[cfg(not(verus_only))]
pub mod run_on_dispatch;
#[cfg_attr(verus_only, verus::trusted)]
pub mod scan_steps;
#[cfg_attr(verus_only, verus::trusted)]
pub mod step;
#[cfg_attr(verus_only, verus::trusted)]
pub mod table_reads;
#[cfg_attr(verus_only, verus::trusted)]
pub mod value;
#[cfg_attr(verus_only, verus::trusted)]
pub mod verified_operator;
#[cfg_attr(verus_only, verus::trusted)]
pub mod verified_query;

pub mod examples;
#[cfg(verus_only)]
mod properties;
#[cfg(verus_only)]
pub mod row_bags;
