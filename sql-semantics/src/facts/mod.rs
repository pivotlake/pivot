//! Facts that the proofs of several operators share. Verus checks all of them, so none
//! has to be trusted.
//!
//! Most of `properties`, `join_properties` and `window_properties` is there to check the
//! definitions in `sql`: they have facts that must hold if those are right.

pub mod added_operators;
pub mod aggregated_values;
pub mod arrivals;
pub mod differences;
pub mod first_bytes;
pub mod group_bags;
pub mod join_properties;
pub mod joined_rows;
pub mod merged_lists;
pub mod packed_bits;
pub mod projected_rows;
pub mod properties;
pub mod row_bags;
pub mod sorted_rows;
pub mod table_rows;
pub mod variant_paths;
pub mod whole_columns;
pub mod window_properties;
pub mod word_bits;
