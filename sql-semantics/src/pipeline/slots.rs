//! Values that one operator publishes while the query runs, and another one reads.
//!
//! The code that creates a slot gives it a rule: which values can be published there. Whoever
//! publishes a value has to prove that the rule allows it, and whoever reads one can rely on it.
//! Until something is published, a slot is empty and says nothing.

#[cfg(verus_only)]
use crate::pipeline::batch::ColumnValues;
use crate::sql::value::Value;
#[cfg(verus_only)]
use arrow_array::ArrayRef;
use arrow_array::{Array, Scalar};
use dispatch::{BoundarySlot, KeyBitset, KeyBitsetSlot};
use planner::types::Type;
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// Has one value: a bound that the rows still needed have to be within.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExBoundarySlot(BoundarySlot);

pub trait ValueSlot {
    /// The type of the value.
    spec fn value_type(&self) -> Type;

    /// Whether `value` can be published. The code that creates the slot chooses this.
    spec fn allows(&self, value: Value) -> bool;
}

impl ValueSlot for BoundarySlot {
    uninterp spec fn value_type(&self) -> Type;

    uninterp spec fn allows(&self, value: Value) -> bool;
}

/// Creates an empty slot with a rule.
#[verifier::external_body]
pub fn create_boundary_slot(
    value_type: Ghost<Type>,
    allows: Ghost<spec_fn(Value) -> bool>,
) -> (slot: Arc<BoundarySlot>)
    ensures
        slot.value_type() == value_type@,
        forall|value: Value| #[trigger] slot.allows(value) == allows@(value),
{
    trusted_body!(Arc::new(BoundarySlot::new()))
}

/// Whether `array` has one value, which the rule of `slot` allows.
pub open spec fn can_be_published(slot: BoundarySlot, array: ArrayRef) -> bool {
    &&& array.column_type() == slot.value_type()
    &&& array.values().len() == 1
    &&& array.values()[0] != Value::Null
    &&& slot.allows(array.values()[0])
}

pub assume_specification[ BoundarySlot::publish_value ](slot: &BoundarySlot, boundary: ArrayRef)
    requires
        can_be_published(*slot, boundary),
;

/// The value that was published last. None if there is none yet.
pub assume_specification[ BoundarySlot::boundary ](slot: &BoundarySlot) -> (value: Option<
    Scalar<ArrayRef>,
>)
    ensures
        value matches Some(value) ==> can_be_published(*slot, array_of(value)),
;

/// An array with one value.
#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExScalar<T: Array>(Scalar<T>);

pub uninterp spec fn array_of<T: Array>(scalar: Scalar<T>) -> T;

pub assume_specification<T: Array>[ Scalar::<T>::into_inner ](scalar: Scalar<T>) -> (array: T)
    ensures
        array == array_of(scalar),
;

/// The set of all keys that the build input of a join has.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExKeyBitset(KeyBitset);

/// Has one set of keys.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExKeyBitsetSlot(KeyBitsetSlot);

pub trait KeySet {
    /// The type of the keys.
    spec fn key_type(&self) -> Type;

    spec fn has_key(&self, key: Value) -> bool;
}

impl KeySet for KeyBitset {
    uninterp spec fn key_type(&self) -> Type;

    uninterp spec fn has_key(&self, key: Value) -> bool;
}

pub trait KeySetSlot {
    /// The type of the keys.
    spec fn key_type(&self) -> Type;

    /// Whether the set that has a key if `has_key` says so can be published. The code that creates
    /// the slot chooses this.
    spec fn allows(&self, has_key: spec_fn(Value) -> bool) -> bool;
}

impl KeySetSlot for KeyBitsetSlot {
    uninterp spec fn key_type(&self) -> Type;

    uninterp spec fn allows(&self, has_key: spec_fn(Value) -> bool) -> bool;
}

/// Which sets of keys can be published. A set is given by whether it has a key.
pub type KeySetRule = spec_fn(spec_fn(Value) -> bool) -> bool;

/// Creates an empty slot with a rule.
#[verifier::external_body]
pub fn create_key_bitset_slot(
    key_type: Ghost<Type>,
    allows: Ghost<KeySetRule>,
) -> (slot: Arc<KeyBitsetSlot>)
    ensures
        slot.key_type() == key_type@,
        forall|has_key: spec_fn(Value) -> bool| #[trigger] slot.allows(has_key) == allows@(has_key),
{
    trusted_body!(Arc::new(KeyBitsetSlot::new()))
}

/// The set of keys. None if there is none yet. A join only publishes one if its keys are whole
/// numbers or dates that are close enough together.
pub assume_specification[ KeyBitsetSlot::get ](slot: &KeyBitsetSlot) -> (keys: Option<
    Arc<KeyBitset>,
>)
    ensures
        keys matches Some(keys) ==> {
            &&& keys.key_type() == slot.key_type()
            &&& slot.allows(|key: Value| keys.has_key(key))
        },
;

/// Adds the positions of those of `keys` that the set has to `survivors`, in their order.
pub assume_specification[ KeyBitset::select ](
    set: &KeyBitset,
    keys: &ArrayRef,
    survivors: &mut Vec<u32>,
)
    requires
        keys.column_type() == set.key_type(),
        keys.values().len() <= u32::MAX,
    ensures
        old(survivors)@.is_prefix_of(final(survivors)@),
        ({
            let selected = final(survivors)@.skip(old(survivors).len() as int);
            let values = keys.values();
            &&& forall|i: int|
                0 <= i < selected.len() ==> #[trigger] selected[i] < values.len() && set.has_key(
                    values[selected[i] as int],
                )
            &&& forall|i: int, j: int|
                0 <= i < j < selected.len() ==> #[trigger] selected[i] < #[trigger] selected[j]
            &&& forall|position: u32|
                position < values.len() && #[trigger] set.has_key(values[position as int])
                    ==> selected.contains(position)
        }),
;

} // verus!
