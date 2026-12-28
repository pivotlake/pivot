//! Reading what a variant has at a path.
//!
//! A scan can read only the parts of a file that have the values at a path. An operator can read
//! a path out of the variants of a batch.

#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
#[cfg(verus_only)]
use crate::pipeline::column_type::{is_null_or_value, pivot_type};
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::value::Value;
#[cfg(verus_only)]
use crate::sql::variant::{VariantValue, pivot_cast_of};
use dispatch::VariantExtract;
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
pub struct ExVariantExtract(VariantExtract);

/// The path of `extract`: the names of its fields.
pub open spec fn path_of(extract: VariantExtract) -> Seq<Seq<char>> {
    extract.path@.map_values(|field: String| field@)
}

/// The type that `extract` casts the value at its path to.
pub open spec fn cast_of(extract: VariantExtract) -> Option<Type> {
    match extract.as_type {
        Some(data_type) => Some(pivot_type(data_type)),
        None => None,
    }
}

/// What `extract` reads out of `variant`.
pub open spec fn read_extract(variant: Expression, extract: VariantExtract) -> Expression {
    Expression::ValueAtPath {
        variant: Box::new(variant),
        path: path_of(extract),
        as_type: cast_of(extract),
    }
}

/// The type of the values that `extract` reads.
pub open spec fn extracted_type(extract: VariantExtract) -> Type {
    match cast_of(extract) {
        Some(as_type) => as_type,
        None => Type::Variant,
    }
}

/// What pivot casts itself has the type that it is cast to.
pub axiom fn pivot_casts_have_their_type(part: VariantValue, as_type: Type)
    ensures
        is_null_or_value(seq![pivot_cast_of(part, as_type)], 0, as_type),
;

/// There is a slice with any bytes that fit into the memory.
pub axiom fn texts_have_slices(text: Seq<u8>)
    requires
        text.len() <= u32::MAX,
    ensures
        exists|slice: &[u8]| slice@ == text,
;

} // verus!
