//! What the operators of a query plan mean, and operators proved to do just that,
//! written for the Verus verifier.
//!
//! These have to be right, because every proof builds on them:
//!
//! - `sql` defines which rows each operator of a plan returns.
//! - `query` says what it means that a query returns the right rows.
//! - `pipeline` has what a chain of operators is built with, and `scan` has how a chain
//!   reads the rows of a table. Next to each interface is the code behind it.
//! - `simd` says what the instructions of the processor do that work on several values at once.
//! - Each `pivot_plan` says which rows a plan returns. Pivot writes such a module
//!   for a plan, and `proved_plan` runs a chain in place of a plan only if pivot
//!   writes the module that the chain is proved for. The chain is proved for any row
//!   groups. Which ones it gets, pivot takes from the plan: a proof cannot tell whether
//!   the row groups that a plan leaves out have no row for it.
//!
//! Verus does not read `arrow_batch`, `run_on_dispatch` and `proved_plan`, nor the parts of
//! the other modules that are marked `#[cfg(not(verus_only))]`.
//!
//! The rest is not trusted. `facts` has what several proofs share, and `calculations` has
//! functions that cast and round numbers. `examples` has whole queries written against the
//! interfaces: `answer_plan` returns the rows that pass some conditions, in two ways,
//! `log_counts` counts rows in groups, `latency_over_time` sums up a column for each bucket of
//! time, `top_services` returns the largest groups in order, `slowest_requests` the first rows in
//! order, `document_rows` reads values at a path of a variant, and `request_teams` joins two
//! tables. `read_pages` decodes the pages of a table in place of pivot's decoder, also those of
//! variants, and `many_at_once` has loops that use `simd`. An `answer_plan` builds the chain for a
//! query, and ensures that the chain returns the rows of the plan.
//!
//! Check everything, with the Verus release that `vstd` in `Cargo.toml` belongs to:
//!
//! ```sh
//! cargo verus focus -p sql-semantics -- --no-cheating
//! ```
//!
//! A plain Rust build leaves out all definitions and proofs, and the modules and
//! imports only they use are marked `#[cfg(verus_only)]`.

// Without the proofs, the parameters, variables and fields only they use are left
// over, and Verus writes `Pair { left }` out as `Pair { left: left }`.
// It cannot read `if let .. && ..` yet, so those are nested. What a loop has done so far is
// said by its index, and Verus knows more about a `Vec` than about a slice. It does not know
// `div_ceil`.
#![cfg_attr(
    not(verus_only),
    allow(
        unused_variables,
        dead_code,
        unused_braces,
        non_shorthand_field_patterns,
        clippy::collapsible_if,
        clippy::manual_div_ceil,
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

pub mod calculations;
pub mod examples;
#[cfg(verus_only)]
pub mod facts;
pub mod pipeline;
#[cfg(not(verus_only))]
pub mod proved_plan;
#[cfg_attr(verus_only, verus::trusted)]
pub mod query;
pub mod scan;
pub mod simd;
pub mod sql;
