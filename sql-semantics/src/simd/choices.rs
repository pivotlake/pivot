//! Chooses between two values without a branch.

#[cfg(verus_only)]
use std::hint::select_unpredictable;
use vstd::prelude::*;

verus! {

/// Rust promises that this returns one of the two values. It is for a condition that the processor
/// cannot predict, where it is faster to have both than to find out too late which one is needed.
pub assume_specification<T>[ select_unpredictable::<T> ](
    condition: bool,
    if_true: T,
    if_false: T,
) -> (chosen: T)
    ensures
        chosen == if condition {
            if_true
        } else {
            if_false
        },
;

} // verus!
#[cfg(test)]
mod tests {
    use std::hint::select_unpredictable;

    #[test]
    fn chooses_the_first_value_if_the_condition_is_true() {
        let chosen = [true, false].map(|condition| select_unpredictable(condition, "a", "b"));

        assert_eq!(chosen, ["a", "b"]);
    }
}
