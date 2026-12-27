//! Which groups a `GROUP BY` returns when a `LIMIT` after it does not need all.

#[cfg(verus_only)]
use crate::sql::compare_type::CompareType;
#[cfg(verus_only)]
use crate::sql::expression::compare;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
#[cfg(not(verus_only))]
use dispatch::GroupLimit;
use vstd::prelude::*;

verus! {

/// Pivot can return more groups than these.
#[derive(Clone, Copy)]
pub enum NeededGroups {
    /// Any `limit` of them.
    Any { limit: usize },
    /// The `limit` groups with the largest results of the function at `slot`. If the next one
    /// has the same result as the last of these, either is right, unless `with_ties` asks for
    /// both.
    Largest { slot: usize, limit: usize, with_ties: bool },
}

impl NeededGroups {
    /// Whether `returned` has the groups of `all` that are needed. A group has the
    /// `key_length` values of its key first.
    pub open spec fn are_in(self, returned: Rows, all: Rows, key_length: nat) -> bool {
        match self {
            NeededGroups::Any { limit } => returned == all || returned.len() >= limit,
            NeededGroups::Largest { slot, limit, with_ties } => {
                let column = (key_length + slot) as int;
                let is_ahead = if with_ties {
                    CompareType::Greater
                } else {
                    CompareType::GreaterEqual
                };
                forall|left_out: Row| #[trigger]
                    all.count(left_out) > returned.count(left_out) ==> returned.filter(
                        |group: Row|
                            compare(group[column], is_ahead, left_out[column]) == Value::Boolean(
                                true,
                            ),
                    ).len() >= limit
            },
        }
    }

    #[cfg(not(verus_only))]
    pub(super) fn into_dispatch(self) -> GroupLimit {
        match self {
            NeededGroups::Any { limit } => GroupLimit::First { limit },
            NeededGroups::Largest { slot, limit, with_ties } => {
                GroupLimit::TopK { slot, limit, with_ties }
            },
        }
    }
}

} // verus!
