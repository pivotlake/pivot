//! Pivot's own `GROUP BY`, for a chain to use like any other operator.
//!
//! It is faster the more it knows: how wide a key is, that a column has no NULL, or that a
//! sum fits 64 bits. A chain picks what it wants by the types it passes, and has to prove what
//! they need. What `GROUP BY` returns is what `aggregate` says, for any of them.
//!
//! - `keys` has what rows can be grouped by, and `slots` which functions there are.
//! - `column_type` says what the columns hold that they read.
//! - `on_dispatch` is the code behind it.
//!
//! A count always fits its 64 bits, and a sum an `i128`: no query has 2^63 rows.

#[cfg_attr(verus_only, verus::trusted)]
pub mod column_type;
#[cfg_attr(verus_only, verus::trusted)]
pub mod keys;
#[cfg(not(verus_only))]
mod on_dispatch;
#[cfg_attr(verus_only, verus::trusted)]
pub mod slots;

use crate::pipeline::batch::Batch;
use crate::pipeline::chain::Chain;
use crate::pipeline::group_by::keys::GroupKey;
#[cfg(not(verus_only))]
use crate::pipeline::group_by::on_dispatch::{SlotOnDispatch, group_on_dispatch};
use crate::pipeline::group_by::slots::AggregateSlots;
#[cfg(verus_only)]
use crate::query::rows_of_workers;
#[cfg(verus_only)]
use crate::sql::aggregate::{AggregateFunction, aggregate};
#[cfg(verus_only)]
use crate::sql::operator::read_columns;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
#[cfg(not(verus_only))]
use dispatch::AggregationValue;
use vstd::prelude::*;

verus! {

/// What is computed for each group.
pub trait GroupValues: Sized {
    #[cfg(not(verus_only))]
    type Values: AggregationValue;

    spec fn functions(&self) -> Seq<AggregateFunction>;

    spec fn can_read(&self, row: Row) -> bool;

    spec fn have_room(&self, rows: Rows) -> bool;

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> Vec<SlotOnDispatch>;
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

    open spec fn can_read(&self, row: Row) -> bool {
        self.slots.can_read(row) && self.slots.read_no_null(row)
    }

    open spec fn have_room(&self, rows: Rows) -> bool {
        self.slots.have_room(rows)
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> Vec<SlotOnDispatch> {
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

    open spec fn can_read(&self, row: Row) -> bool {
        self.slots.can_read(row)
    }

    open spec fn have_room(&self, rows: Rows) -> bool {
        self.slots.have_room(rows)
    }

    #[cfg(not(verus_only))]
    fn into_dispatch(self) -> Vec<SlotOnDispatch> {
        self.slots.into_dispatch()
    }
}

impl<B: Batch + Send + 'static> Chain<B> {
    /// Adds pivot's `GROUP BY`. It returns the columns of `key` and then one for each
    /// function, and each group once, from any worker. It takes all batches before it sends one.
    #[verifier::external_body]
    pub fn group_by<Key: GroupKey, Values: GroupValues>(self, key: Key, values: Values) -> (groups:
        Chain<B>)
        requires
            key.columns().len() > 0,
            forall|taken: Seq<Seq<B>>|
                taken.len() == self.worker_count() && #[trigger] self.can_send(taken, false)
                    ==> values.have_room(rows_of_workers(taken)),
            forall|taken: Seq<Seq<B>>, row: Row|
                taken.len() == self.worker_count() && #[trigger] self.can_send(taken, false)
                    && #[trigger] rows_of_workers(taken).count(row) > 0 ==> key.can_hold(row)
                    && values.can_read(row),
        ensures
            groups.worker_count() == self.worker_count(),
            forall|sent: Seq<Seq<B>>, is_finished: bool| #[trigger]
                groups.can_send(sent, is_finished) ==> {
                    &&& sent.len() == self.worker_count()
                    &&& {
                        ||| !is_finished && rows_of_workers(sent).len() == 0
                        ||| exists|taken: Seq<Seq<B>>|
                            {
                                let all_groups = aggregate(
                                    rows_of_workers(taken),
                                    read_columns(key.columns()),
                                    values.functions(),
                                );
                                &&& taken.len() == self.worker_count()
                                &&& #[trigger] self.can_send(taken, true)
                                &&& rows_of_workers(sent).subset_of(all_groups)
                                &&& is_finished ==> rows_of_workers(sent) == all_groups
                            }
                    }
                },
    {
        trusted_body!(B::chain_on_dispatch(self, |spec| group_on_dispatch(spec, key, values)))
    }
}

} // verus!
