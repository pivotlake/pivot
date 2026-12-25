//! What the operators of a query plan mean, and operators proved to do just that,
//! written for the Verus verifier.
//!
//! The trusted modules have to be right, because every proof builds on them:
//!
//! - `value`, `expression` and `operator` define which rows each operator of a plan
//!   returns. They never run and are as simple as possible, so that a person can
//!   check them by reading. Verus cannot tell whether they match SQL.
//! - `query` says what it means that a query returns the right rows.
//! - `batch` says what the functions on a batch do. `arrow_batch` is the code behind
//!   it, for Arrow batches.
//! - `verified_operator` is the interface of an operator of a pipeline.
//! - `chain` says what pivot promises about running a chain of operators on several
//!   workers: which worker runs which operator, and where the items in the channels
//!   between two operators go. `run_on_dispatch` is the code behind it.
//! - `table_reads` says what a request for rows of a table asks for, and
//!   `request_injector` where an operator sends one.
//! - `scan_operators` says what pivot promises about a scan, from the requests to the
//!   batches. `parquet_scan` is the code behind it, for a Parquet table.
//!
//! - Each `pivot_plan` says which rows a plan returns. Pivot writes such a module
//!   for a plan, and `proved_plan` runs a chain in place of a plan only if pivot
//!   writes the module that the chain is proved for. The chain is proved for any row
//!   groups. Which ones it gets, pivot takes from the plan: a proof cannot tell whether
//!   the row groups that a plan leaves out have no row for it.
//!
//! Verus does not read `arrow_batch`, `run_on_dispatch`, `parquet_scan` and
//! `proved_plan`, nor the parts of the other modules that are marked
//! `#[cfg(not(verus_only))]`.
//!
//! The rest is not trusted. `properties` proves facts that must hold if the
//! definitions are right. `row_bags`, `group_bags`, `aggregated_values`, `projected_rows`,
//! `joined_rows` and `arrivals` have facts that other proofs share. `examples` has whole
//! queries written against the interfaces: `answer_plan` returns the rows that pass some
//! conditions, `log_counts` counts rows in groups, `latency_over_time` sums up a column for
//! each bucket of time, `top_services` returns the largest groups in order, and
//! `request_teams` joins two tables. An `answer_plan` builds the chain for a query, and
//! ensures that the chain returns the rows of the plan.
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
// It cannot read `if let .. && ..` yet, so those are nested. What a loop has done so far is
// said by its index, and Verus knows more about a `Vec` than about a slice.
#![cfg_attr(
    not(verus_only),
    allow(
        unused_variables,
        dead_code,
        non_shorthand_field_patterns,
        clippy::collapsible_if,
        clippy::needless_range_loop,
        clippy::ptr_arg,
        clippy::too_many_arguments
    )
)]

// What pivot writes names this crate the way a crate that uses it does.
extern crate self as sql_semantics;

/// The body of a function Verus trusts and does not read.
#[cfg(not(verus_only))]
macro_rules! trusted_body {
    ($body:expr) => {
        $body
    };
}
#[cfg(verus_only)]
macro_rules! trusted_body {
    ($body:expr) => {
        unimplemented!()
    };
}

#[cfg(verus_only)]
pub mod aggregated_values;
#[cfg(verus_only)]
pub mod arrivals;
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
pub mod proved_plan;
#[cfg_attr(verus_only, verus::trusted)]
pub mod query;
#[cfg_attr(verus_only, verus::trusted)]
pub mod request_injector;
#[cfg(not(verus_only))]
pub mod run_on_dispatch;
#[cfg_attr(verus_only, verus::trusted)]
pub mod scan_operators;
#[cfg_attr(verus_only, verus::trusted)]
pub mod table_reads;
#[cfg_attr(verus_only, verus::trusted)]
pub mod value;
#[cfg_attr(verus_only, verus::trusted)]
pub mod verified_operator;

pub mod examples;
#[cfg(verus_only)]
pub mod group_bags;
#[cfg(verus_only)]
pub mod joined_rows;
#[cfg(verus_only)]
pub mod projected_rows;
#[cfg(verus_only)]
mod properties;
#[cfg(verus_only)]
pub mod row_bags;
