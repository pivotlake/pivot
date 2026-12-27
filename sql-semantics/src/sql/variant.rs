//! What a query reads out of a variant.

use crate::sql::value::{Value, VariantValue};
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// What `variant` has at `path`, cast to `as_type`, or NULL if it has nothing there. The path names
/// a field of the variant, then a field of that one, and so on. Without a type this is a variant
/// too.
pub uninterp spec fn find_at_path(
    variant: VariantValue,
    path: Seq<Seq<char>>,
    as_type: Option<Type>,
) -> Value;

/// The same for a value that can be NULL.
pub open spec fn value_at_path(value: Value, path: Seq<Seq<char>>, as_type: Option<Type>) -> Value {
    match value {
        Value::Variant(variant) => find_at_path(variant, path, as_type),
        Value::Null => Value::Null,
        _ => arbitrary(),
    }
}

/// Reading a path of what is at another path is the same as reading both paths as one.
pub axiom fn paths_can_be_read_as_one(
    variant: VariantValue,
    first: Seq<Seq<char>>,
    second: Seq<Seq<char>>,
    as_type: Option<Type>,
)
    ensures
        value_at_path(find_at_path(variant, first, None), second, as_type) == find_at_path(
            variant,
            first + second,
            as_type,
        ),
;

} // verus!
