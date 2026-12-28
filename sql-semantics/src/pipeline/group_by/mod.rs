//! What dispatch promises about its `GROUP BY`.
//!
//! It is faster the more its types say: which type a key has, that a column has no NULL, or that
//! a sum fits 64 bits. A chain has to prove that this is right. What `GROUP BY` returns is what
//! `aggregate_to_any` says, for any of them.
//!
//! - `keys` has what rows can be grouped by, and `values` what can be computed for each group.
//! - `limit` says which groups are returned if a `LIMIT` comes after it.
//!
//! A proof has to name `promises_of_types` to use what dispatch promises about a type, and to
//! call `compiled_keeps_its_functions` for a `Compiled`.

#[cfg_attr(verus_only, verus::trusted)]
pub mod distinct_count;
#[cfg_attr(verus_only, verus::trusted)]
pub mod keys;
#[cfg_attr(verus_only, verus::trusted)]
pub mod limit;
#[cfg_attr(verus_only, verus::trusted)]
pub mod values;

#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, has_columns, pick_columns};
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types};
#[cfg(verus_only)]
use crate::pipeline::column_type::pivot_type;
use crate::pipeline::group_by::keys::KeyColumn;
#[cfg(verus_only)]
use crate::pipeline::group_by::keys::key_columns;
#[cfg(verus_only)]
use crate::pipeline::group_by::limit::has_needed_groups;
use crate::pipeline::group_by::values::KeptValues;
#[cfg(verus_only)]
use crate::pipeline::group_by::values::{function_of, kept_values};
#[cfg(verus_only)]
use crate::pipeline::stored_integer::reinterpret_first;
#[cfg(verus_only)]
use crate::query::rows_of_workers;
#[cfg(verus_only)]
use crate::sql::aggregate::{AggregateFunction, aggregate_to_any};
#[cfg(verus_only)]
use crate::sql::operator::{for_each_row, read_columns};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use dispatch::AggregationSlot;
#[cfg(verus_only)]
use dispatch::{AggregationValue, GroupLimit, KeyExtractor, RecordBatchOperatorSpec};
#[cfg(verus_only)]
use planner::types::Type;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

pub broadcast group promises_of_types {
    keys::int_key_reads_integers,
    keys::string_key_reads_texts,
    keys::int_pair_key_reads_integers,
    keys::int_string_key_reads_both,
    keys::row_key_reads_its_schema,
    distinct_count::hash_only_key_counts_integers,
    distinct_count::other_keys_count_what_they_read,
    values::no_mask_allows_no_nulls,
    values::mask_allows_nulls,
    values::dynamic_keeps_64_bits,
    values::dynamic_keeps_128_bits,
    values::distinct_keeps_nothing,
}

/// What a `GROUP BY` groups by and computes.
pub ghost struct Grouping {
    /// The columns of the input that are the key.
    pub keys: Seq<usize>,
    /// How each of them is read.
    pub key_columns: Seq<KeyColumn>,
    pub slots: Seq<AggregationSlot>,
    pub kept_values: KeptValues,
}

impl Grouping {
    /// Whether it can read batches whose columns have `types`.
    pub open spec fn can_read(self, types: Seq<Type>) -> bool {
        &&& self.keys.len() == self.key_columns.len() > 0
        &&& has_columns(types, self.keys)
        &&& forall|i: int|
            0 <= i < self.keys.len() ==> (#[trigger] self.key_columns[i]).can_read(
                types[self.keys[i] as int],
            )
        &&& self.kept_values.can_compute(self.slots, types)
    }

    /// Whether `rows` only have the values that its types allow.
    pub open spec fn can_hold(self, types: Seq<Type>, rows: Rows) -> bool {
        &&& forall|row: Row, i: int|
            #![trigger rows.count(row), self.key_columns[i]]
            rows.count(row) > 0 && 0 <= i < self.keys.len()
                && !self.key_columns[i].can_hold_nulls() ==> row[self.keys[i] as int]
                != Value::Null
        &&& forall|i: int|
            0 <= i < self.slots.len() ==> self.kept_values.can_hold(
                i,
                #[trigger] self.slots[i],
                types,
                rows,
            )
    }

    pub open spec fn functions(self, types: Seq<Type>) -> Seq<AggregateFunction> {
        self.slots.map_values(|slot: AggregationSlot| function_of(slot, types))
    }

    /// The types of the first columns of the groups.
    pub open spec fn returned_key_types(self) -> Seq<Type> {
        self.key_columns.map_values(|column: KeyColumn| column.returned_type())
    }

    pub open spec fn output_types(self) -> Seq<Type> {
        self.returned_key_types() + self.slots.map_values(
            |slot: AggregationSlot| pivot_type(slot.output_type),
        )
    }

    /// Whether `groups` are right for an input of `rows`: first the columns of the key, and then
    /// one for each function.
    pub open spec fn are_groups_of(self, groups: Rows, types: Seq<Type>, rows: Rows) -> bool {
        exists|right_groups: Rows| #[trigger]
            aggregate_to_any(rows, read_columns(self.keys), self.functions(types))(right_groups)
                && groups == return_keys_as(
                right_groups,
                pick_columns(types, self.keys),
                self.returned_key_types(),
            )
    }
}

/// `groups` when the integers of their keys, which had the types `from`, are read as types `to`.
pub open spec fn return_keys_as(groups: Rows, from: Seq<Type>, to: Seq<Type>) -> Rows {
    if from == to {
        groups
    } else {
        for_each_row(groups, |group: Row| Multiset::singleton(reinterpret_first(group, from, to)))
    }
}

/// What a call of `group_by_aggregate` with these arguments groups by and computes.
pub open spec fn grouping_of<Key: KeyExtractor, Values: AggregationValue + ?Sized>(
    keys: Seq<usize>,
    slots: Seq<AggregationSlot>,
    key_config: Key::Config,
) -> Grouping {
    Grouping {
        keys,
        key_columns: key_columns::<Key>(key_config),
        slots,
        kept_values: kept_values::<Values>(),
    }
}

/// Whether dispatch can do `grouping` for what `input` sends, whose columns have `types`.
pub open spec fn can_be_grouped(
    input: RecordBatchOperatorSpec,
    types: Seq<Type>,
    grouping: Grouping,
    limit: Option<GroupLimit>,
) -> bool {
    &&& sends_types(input, types)
    &&& grouping.can_read(types)
    &&& forall|taken: Seq<Seq<RecordBatch>>|
        taken.len() == input.worker_count() && #[trigger] input.can_send(taken, false)
            ==> grouping.can_hold(types, rows_of_workers(taken))
    &&& limit matches Some(GroupLimit::TopK { slot, limit, .. }) ==> {
        &&& limit > 0
        &&& slot < grouping.slots.len()
        &&& grouping.kept_values.can_find_largest(grouping.slots[slot as int], types)
    }
}

/// Whether `groups` sends the groups of what `input` sends, from any worker. It takes all
/// batches before it sends one.
pub open spec fn sends_groups(
    groups: RecordBatchOperatorSpec,
    input: RecordBatchOperatorSpec,
    types: Seq<Type>,
    grouping: Grouping,
    limit: Option<GroupLimit>,
) -> bool {
    forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
        groups.can_send(sent, is_finished) ==> {
            &&& sent.len() == input.worker_count()
            &&& {
                ||| !is_finished && rows_of_workers(sent).len() == 0
                ||| exists|taken: Seq<Seq<RecordBatch>>, all: Rows|
                    {
                        &&& taken.len() == input.worker_count()
                        &&& #[trigger] input.can_send(taken, true)
                        &&& #[trigger] grouping.are_groups_of(all, types, rows_of_workers(taken))
                        &&& rows_of_workers(sent).subset_of(all)
                        &&& is_finished ==> has_needed_groups(
                            rows_of_workers(sent),
                            all,
                            limit,
                            grouping.keys.len(),
                        )
                    }
            }
        }
}

pub assume_specification<
    Key: KeyExtractor,
    Values: AggregationValue + ?Sized,
>[ RecordBatchOperatorSpec::group_by_aggregate::<Key, Values> ](
    input: RecordBatchOperatorSpec,
    key_cols: Vec<usize>,
    value_slots: Vec<AggregationSlot>,
    output_limit: Option<GroupLimit>,
    key_config: Key::Config,
) -> (groups: RecordBatchOperatorSpec)
    requires
        exists|types: Seq<Type>| #[trigger]
            can_be_grouped(
                input,
                types,
                grouping_of::<Key, Values>(key_cols@, value_slots@, key_config),
                output_limit,
            ),
    ensures
        groups.worker_count() == input.worker_count(),
        ({
            let grouping = grouping_of::<Key, Values>(key_cols@, value_slots@, key_config);
            &&& sends_types(groups, grouping.output_types())
            &&& forall|types: Seq<Type>| #[trigger]
                can_be_grouped(input, types, grouping, output_limit) ==> sends_groups(
                    groups,
                    input,
                    types,
                    grouping,
                    output_limit,
                )
        }),
;

} // verus!
