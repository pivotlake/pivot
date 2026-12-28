//! Which groups a `GROUP BY` returns when a `LIMIT` after it does not need all.

#[cfg(verus_only)]
use crate::sql::compare_type::CompareType;
#[cfg(verus_only)]
use crate::sql::expression::compare;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
use dispatch::GroupLimit;
use vstd::prelude::*;

verus! {

/// Dispatch can always return more groups than it is asked for.
///
/// - `First`: any `limit` of them.
/// - `TopK`: the `limit` groups with the largest results of the function at `slot`. If the next
///   one has the same result as the last of these, either is right, unless `with_ties` asks for
///   both.
#[verifier::external_type_specification]
pub struct ExGroupLimit(GroupLimit);

/// Whether `returned` has the groups of `all` that `limit` asks for. A group has the
/// `key_length` values of its key first.
pub open spec fn has_needed_groups(
    returned: Rows,
    all: Rows,
    limit: Option<GroupLimit>,
    key_length: nat,
) -> bool {
    match limit {
        None => returned == all,
        Some(GroupLimit::First { limit }) => returned == all || returned.len() >= limit,
        Some(GroupLimit::TopK { slot, limit, with_ties }) => {
            let column = (key_length + slot) as int;
            let is_ahead = if with_ties {
                CompareType::Greater
            } else {
                CompareType::GreaterEqual
            };
            forall|left_out: Row| #[trigger]
                all.count(left_out) > returned.count(left_out) ==> returned.filter(
                    |group: Row|
                        compare(group[column], is_ahead, left_out[column]) == Value::Boolean(true),
                ).len() >= limit
        },
    }
}

} // verus!
