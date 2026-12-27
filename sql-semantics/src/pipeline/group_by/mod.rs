//! Pivot's own `GROUP BY`, for a chain to use like any other operator.
//!
//! It is faster the more it knows: which type a key has, that a column has no NULL, or that a
//! sum fits 64 bits. A chain picks what it wants by the types it passes, and has to prove what
//! they need. What `GROUP BY` returns is what `aggregate_to_any` says, for any of them.
//!
//! - `keys` has what rows can be grouped by, and `slots` which functions there are.
//!   `slot_list` has the same for a list of functions, over columns of any type.
//! - `limit` says which groups are needed if a `LIMIT` comes after it.
//! - `integer_value` has the values that it keeps as integers.
//! - `on_dispatch` is the code behind it.
//!
//! A count always fits its 64 bits, and a sum an `i128`: no query has 2^60 rows.

#[cfg_attr(verus_only, verus::trusted)]
pub mod integer_value;
#[cfg_attr(verus_only, verus::trusted)]
pub mod keys;
#[cfg_attr(verus_only, verus::trusted)]
pub mod limit;
#[cfg(not(verus_only))]
mod on_dispatch;
#[cfg_attr(verus_only, verus::trusted)]
pub mod slot_list;
#[cfg_attr(verus_only, verus::trusted)]
pub mod slots;

#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
use crate::pipeline::chain::Chain;
#[cfg(verus_only)]
use crate::pipeline::chain::sends_types;
use crate::pipeline::group_by::keys::GroupKey;
#[cfg(verus_only)]
use crate::pipeline::group_by::keys::{columns_of_key, key_can_hold, key_can_read, types_of_key};
use crate::pipeline::group_by::limit::NeededGroups;
#[cfg(not(verus_only))]
use crate::pipeline::group_by::on_dispatch::group_on_dispatch;
use crate::pipeline::group_by::slots::AggregateSlots;
#[cfg(verus_only)]
use crate::query::rows_of_workers;
#[cfg(verus_only)]
use crate::sql::aggregate::{AggregateFunction, aggregate_to_any};
#[cfg(verus_only)]
use crate::sql::operator::read_columns;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
use arrow_array::RecordBatch;
#[cfg(not(verus_only))]
use dispatch::{AggregationSlot, AggregationValue, Distinct};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// What is computed for each group.
pub trait GroupValues: Sized {
    #[cfg(not(verus_only))]
    type Values: AggregationValue + ?Sized;

    spec fn functions(&self) -> Seq<AggregateFunction>;

    /// Whether pivot has all of these functions.
    spec fn is_supported(&self) -> bool;

    /// Whether the functions can read batches whose columns have `types`.
    spec fn can_read(&self, types: Seq<Type>) -> bool;

    /// The types of the columns with their results.
    spec fn output_types(&self) -> Seq<Type>;

    /// Whether the values they read from `row` are ones that they were told to expect.
    spec fn can_hold(&self, row: Row) -> bool;

    spec fn have_room(&self, rows: Rows) -> bool;

    /// Whether pivot can tell which groups have the largest results of function `slot`.
    spec fn can_find_largest(&self, slot: int) -> bool;

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> Vec<AggregationSlot>;
}

/// No function at all: each group is just its key, as `SELECT DISTINCT` returns it.
pub struct NoValues {}

impl GroupValues for NoValues {
    #[cfg(not(verus_only))]
    type Values = Distinct;

    open spec fn functions(&self) -> Seq<AggregateFunction> {
        seq![]
    }

    open spec fn is_supported(&self) -> bool {
        true
    }

    open spec fn can_read(&self, types: Seq<Type>) -> bool {
        true
    }

    open spec fn output_types(&self) -> Seq<Type> {
        seq![]
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        true
    }

    open spec fn have_room(&self, rows: Rows) -> bool {
        true
    }

    open spec fn can_find_largest(&self, slot: int) -> bool {
        false
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> Vec<AggregationSlot> {
        vec![]
    }
}

/// The functions of `slots`, over columns that have no NULL.
pub struct WithoutNulls<Slots> {
    pub slots: Slots,
}

impl<Slots: AggregateSlots> GroupValues for WithoutNulls<Slots> {
    #[cfg(not(verus_only))]
    type Values = Slots::WithoutNulls;

    open spec fn functions(&self) -> Seq<AggregateFunction> {
        self.slots.functions()
    }

    open spec fn is_supported(&self) -> bool {
        self.slots.is_supported()
    }

    open spec fn can_read(&self, types: Seq<Type>) -> bool {
        self.slots.can_read(types)
    }

    open spec fn output_types(&self) -> Seq<Type> {
        self.slots.output_types()
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        self.slots.can_hold(row) && self.slots.read_no_null(row)
    }

    open spec fn have_room(&self, rows: Rows) -> bool {
        self.slots.have_room(rows)
    }

    open spec fn can_find_largest(&self, slot: int) -> bool {
        self.slots.can_find_largest(slot, false)
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> Vec<AggregationSlot> {
        self.slots.into_dispatch()
    }
}

/// The functions of `slots`, over columns that can have NULLs.
pub struct WithNulls<Slots> {
    pub slots: Slots,
}

impl<Slots: AggregateSlots> GroupValues for WithNulls<Slots> {
    #[cfg(not(verus_only))]
    type Values = Slots::WithNulls;

    open spec fn functions(&self) -> Seq<AggregateFunction> {
        self.slots.functions()
    }

    open spec fn is_supported(&self) -> bool {
        self.slots.is_supported()
    }

    open spec fn can_read(&self, types: Seq<Type>) -> bool {
        self.slots.can_read(types)
    }

    open spec fn output_types(&self) -> Seq<Type> {
        self.slots.output_types()
    }

    open spec fn can_hold(&self, row: Row) -> bool {
        self.slots.can_hold(row)
    }

    open spec fn have_room(&self, rows: Rows) -> bool {
        self.slots.have_room(rows)
    }

    open spec fn can_find_largest(&self, slot: int) -> bool {
        self.slots.can_find_largest(slot, true)
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> Vec<AggregationSlot> {
        self.slots.into_dispatch()
    }
}

/// Whether pivot's `GROUP BY` can take what `input` sends.
pub open spec fn can_be_grouped<Key: GroupKey, Values: GroupValues>(
    input: Chain<RecordBatch>,
    key: Key,
    values: Values,
) -> bool {
    &&& key.key_columns().len() > 0
    &&& key.is_supported()
    &&& values.is_supported()
    &&& exists|types: Seq<Type>| #[trigger]
        sends_types(input, types) && key_can_read(key, types) && values.can_read(types)
    &&& forall|taken: Seq<Seq<RecordBatch>>|
        taken.len() == input.worker_count() && #[trigger] input.can_send(taken, false)
            ==> values.have_room(rows_of_workers(taken))
    &&& forall|taken: Seq<Seq<RecordBatch>>, row: Row|
        taken.len() == input.worker_count() && #[trigger] input.can_send(taken, false)
            && #[trigger] rows_of_workers(taken).count(row) > 0 ==> key_can_hold(key, row)
            && values.can_hold(row)
}

/// Whether `all_groups` can be the groups of what `input` sends.
pub open spec fn are_groups_of<Key: GroupKey, Values: GroupValues>(
    all_groups: Rows,
    input: Chain<RecordBatch>,
    key: Key,
    values: Values,
) -> bool {
    exists|taken: Seq<Seq<RecordBatch>>|
        {
            &&& taken.len() == input.worker_count()
            &&& #[trigger] input.can_send(taken, true)
            &&& aggregate_to_any(
                rows_of_workers(taken),
                read_columns(columns_of_key(key)),
                values.functions(),
            )(all_groups)
        }
}

impl Chain<RecordBatch> {
    /// Adds pivot's `GROUP BY`. It returns the columns of `key` and then one for each
    /// function, and each group once, from any worker. It takes all batches before it sends one.
    #[verifier::external_body]
    pub fn group_by<Key: GroupKey, Values: GroupValues>(self, key: Key, values: Values) -> (groups:
        Chain<RecordBatch>)
        requires
            can_be_grouped(self, key, values),
        ensures
            groups.worker_count() == self.worker_count(),
            sends_types(groups, types_of_key(key) + values.output_types()),
            forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
                groups.can_send(sent, is_finished) ==> {
                    &&& sent.len() == self.worker_count()
                    &&& {
                        ||| !is_finished && rows_of_workers(sent).len() == 0
                        ||| exists|all_groups: Rows| #[trigger]
                            are_groups_of(all_groups, self, key, values) && {
                                &&& rows_of_workers(sent).subset_of(all_groups)
                                &&& is_finished ==> rows_of_workers(sent) == all_groups
                            }
                    }
                },
    {
        trusted_body!({
            let batches = Chain::into_batches(self);
            Chain::from_batches(group_on_dispatch(batches, key, values, None))
        })
    }

    /// The same, but it leaves out groups that are not `needed`.
    #[verifier::external_body]
    pub fn group_by_with_limit<Key: GroupKey, Values: GroupValues>(
        self,
        key: Key,
        values: Values,
        needed: NeededGroups,
    ) -> (groups: Chain<RecordBatch>)
        requires
            can_be_grouped(self, key, values),
            needed matches NeededGroups::Largest { slot, limit, .. } ==> {
                &&& limit > 0
                &&& slot < values.functions().len()
                &&& values.can_find_largest(slot as int)
            },
        ensures
            groups.worker_count() == self.worker_count(),
            sends_types(groups, types_of_key(key) + values.output_types()),
            forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
                groups.can_send(sent, is_finished) ==> {
                    &&& sent.len() == self.worker_count()
                    &&& {
                        ||| !is_finished && rows_of_workers(sent).len() == 0
                        ||| exists|all_groups: Rows| #[trigger]
                            are_groups_of(all_groups, self, key, values) && {
                                &&& rows_of_workers(sent).subset_of(all_groups)
                                &&& is_finished ==> needed.are_in(
                                    rows_of_workers(sent),
                                    all_groups,
                                    key.key_columns().len(),
                                )
                            }
                    }
                },
    {
        trusted_body!({
            let batches = Chain::into_batches(self);
            let needed = needed.into_dispatch();
            Chain::from_batches(group_on_dispatch(batches, key, values, Some(needed)))
        })
    }
}

} // verus!
