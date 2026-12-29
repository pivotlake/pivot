//! What a chain of operators is built with, and what pivot promises about it.
//!
//! - `batch` says what Arrow's functions on a batch do, and adds some, whose code is in
//!   `arrow_batch`. `column` reads the values of a column, and `column_value` lists the Rust
//!   types that they can have. `nested_column` reads structs, lists and maps.
//! - `column_type` says which values the columns of each type can have, and `stored_integer`
//!   which integers Arrow holds for them.
//! - `extract` reads what a variant has at a path, and creates variants.
//! - `bytes` hashes and compares texts, and reads numbers from bytes. `blocks` writes several values
//!   at once. `bitmaps` says what dispatch's functions on lists of bits do, and `views` how Arrow
//!   holds the texts of a column.
//! - `operator` says what an operator of dispatch has to do to be proved. `collected_items` is
//!   for an operator that uses another one.
//! - `new_column` writes the columns of a new batch.
//! - `ring_memory` says what dispatch promises about pivot's own memory, where an operator keeps
//!   its values.
//! - `chain` says what dispatch promises about running a chain of operators on several
//!   workers: which worker runs which operator. `channels` says where the items between two
//!   operators go.
//! - `sources` says how a chain starts that does not scan a table.
//! - `batch_chain` is a chain of batches that pivot's own operators can be added to. `aggregate`,
//!   `group_by`, `join`, `limit`, `map`, `row_filter`, `sort`, `unnest` and `window` say what these
//!   do. With `shared_batches`, several chains read what another one sends.
//! - `slots` have values that one operator publishes while the query runs, and another one reads.
//! - `chain_after` says the same about an operator that starts when another chain has finished.
//!   `start_after` is the code behind it.

#[cfg_attr(verus_only, verus::trusted)]
pub mod aggregate;
#[cfg_attr(verus_only, verus::trusted)]
#[cfg_attr(verus_only, verifier::external)]
pub(crate) mod arrow_batch;
#[cfg_attr(verus_only, verus::trusted)]
pub mod batch;
#[cfg_attr(verus_only, verus::trusted)]
pub mod batch_chain;
#[cfg_attr(verus_only, verus::trusted)]
pub mod bitmaps;
#[cfg_attr(verus_only, verus::trusted)]
pub mod blocks;
#[cfg_attr(verus_only, verus::trusted)]
pub mod bytes;
#[cfg_attr(verus_only, verus::trusted)]
pub mod chain;
#[cfg_attr(verus_only, verus::trusted)]
pub mod chain_after;
#[cfg_attr(verus_only, verus::trusted)]
pub mod channels;
pub mod collected_items;
#[cfg_attr(verus_only, verus::trusted)]
pub mod column;
#[cfg_attr(verus_only, verus::trusted)]
pub mod column_type;
#[cfg_attr(verus_only, verus::trusted)]
pub mod column_value;
#[cfg_attr(verus_only, verus::trusted)]
pub mod extract;
#[cfg_attr(verus_only, verus::trusted)]
pub mod group_by;
#[cfg_attr(verus_only, verus::trusted)]
pub mod join;
#[cfg_attr(verus_only, verus::trusted)]
pub mod limit;
#[cfg_attr(verus_only, verus::trusted)]
pub mod map;
#[cfg_attr(verus_only, verus::trusted)]
pub mod nested_column;
#[cfg_attr(verus_only, verus::trusted)]
pub mod new_column;
#[cfg_attr(verus_only, verus::trusted)]
pub mod operator;
#[cfg_attr(verus_only, verus::trusted)]
pub mod ring_memory;
#[cfg_attr(verus_only, verus::trusted)]
pub mod row_filter;
#[cfg_attr(verus_only, verus::trusted)]
pub mod shared_batches;
#[cfg_attr(verus_only, verus::trusted)]
pub mod slots;
#[cfg_attr(verus_only, verus::trusted)]
pub mod sort;
#[cfg_attr(verus_only, verus::trusted)]
pub mod sources;
#[cfg_attr(verus_only, verus::trusted)]
#[cfg_attr(verus_only, verifier::external)]
mod start_after;
#[cfg_attr(verus_only, verus::trusted)]
pub mod stored_integer;
#[cfg_attr(verus_only, verus::trusted)]
pub mod unnest;
#[cfg_attr(verus_only, verus::trusted)]
pub mod views;
#[cfg_attr(verus_only, verus::trusted)]
pub mod window;
#[cfg(not(verus_only))]
mod write_arrow;
