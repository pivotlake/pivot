//! What dispatch promises about computing functions over all rows, as a query with functions but
//! without a `GROUP BY` does.
//!
//! It keeps the results in 64 or 128 bits. A chain has to prove that this is enough.

#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types};
#[cfg(verus_only)]
use crate::pipeline::column_type::{is_float, is_integer, pivot_type};
#[cfg(verus_only)]
use crate::pipeline::group_by::values::{
    can_return_type, fits_64_bits, function_of, is_time, sums_have_room,
};
#[cfg(verus_only)]
use crate::query::rows_of_workers;
#[cfg(verus_only)]
use crate::sql::aggregate::aggregate_to_any;
#[cfg(verus_only)]
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use dispatch::{
    AggregationKind, AggregationSlot, F64Cell, IntCell, RecordBatchOperatorSpec, WideCell,
};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// Whether `Cell` has 128 bits instead of 64. Nothing says it for a type that is not from
/// dispatch.
pub uninterp spec fn is_wide_cell<Cell>() -> Option<bool>;

pub broadcast axiom fn i64_has_64_bits()
    ensures
        #[trigger] is_wide_cell::<i64>() == Some(false),
;

pub broadcast axiom fn i128_has_128_bits()
    ensures
        #[trigger] is_wide_cell::<i128>() == Some(true),
;

pub broadcast group sizes_of_cells {
    i64_has_64_bits,
    i128_has_128_bits,
}

/// Whether dispatch has the function of `slot` for its column. Others have to be cast.
pub open spec fn can_compute(slot: AggregationSlot, types: Seq<Type>, is_wide: bool) -> bool {
    let column_type = types[slot.column as int];
    let is_number = is_integer(column_type) && !(column_type is UInt64) || is_float(column_type)
        || column_type is Decimal;
    &&& !(slot.kind is CountStar) ==> slot.column < types.len()
    &&& can_return_type(slot, types, is_wide)
    &&& match slot.kind {
        AggregationKind::CountStar | AggregationKind::Count => true,
        AggregationKind::Sum => is_number && (is_wide || fits_64_bits(column_type)),
        AggregationKind::Min | AggregationKind::Max => {
            ||| column_type is Utf8
            ||| (is_number || is_time(column_type)) && (is_wide || fits_64_bits(column_type))
        },
        // Batches can hold a variant in different ways, and it returns the one that it has.
        AggregationKind::First | AggregationKind::AnyValue => !(column_type is Variant),
    }
}

/// Whether dispatch can compute `slots` over what `chain` sends, whose columns have `types`.
pub open spec fn can_be_aggregated(
    chain: RecordBatchOperatorSpec,
    types: Seq<Type>,
    slots: Seq<AggregationSlot>,
    is_wide: bool,
) -> bool {
    &&& sends_types(chain, types)
    &&& slots.len() > 0
    &&& forall|i: int| 0 <= i < slots.len() ==> can_compute(#[trigger] slots[i], types, is_wide)
    &&& forall|taken: Seq<Seq<RecordBatch>>, i: int|
        #![trigger chain.can_send(taken, false), slots[i]]
        taken.len() == chain.worker_count() && chain.can_send(taken, false) && 0 <= i < slots.len()
            && slots[i].kind is Sum ==> sums_have_room(
            rows_of_workers(taken),
            slots[i].column as int,
            types[slots[i].column as int],
            is_wide,
        )
}

/// Sends one row, which has a result for each slot. It takes all batches first.
pub assume_specification<A: IntCell + F64Cell + WideCell>[ RecordBatchOperatorSpec::aggregate::<
    A,
> ](chain: RecordBatchOperatorSpec, slots: Vec<AggregationSlot>) -> (results:
    RecordBatchOperatorSpec)
    requires
        is_wide_cell::<A>() is Some,
        exists|types: Seq<Type>| #[trigger]
            can_be_aggregated(chain, types, slots@, is_wide_cell::<A>()->0),
    ensures
        results.worker_count() == chain.worker_count(),
        sends_types(
            results,
            slots@.map_values(|slot: AggregationSlot| pivot_type(slot.output_type)),
        ),
        forall|types: Seq<Type>, sent: Seq<Seq<RecordBatch>>, is_finished: bool|
            #[trigger] can_be_aggregated(chain, types, slots@, is_wide_cell::<A>()->0)
                && #[trigger] results.can_send(sent, is_finished) ==> {
                &&& sent.len() == chain.worker_count()
                &&& {
                    ||| !is_finished && rows_of_workers(sent).len() == 0
                    ||| exists|taken: Seq<Seq<RecordBatch>>|
                        {
                            &&& taken.len() == chain.worker_count()
                            &&& #[trigger] chain.can_send(taken, true)
                            &&& aggregate_to_any(
                                rows_of_workers(taken),
                                seq![],
                                slots@.map_values(|slot: AggregationSlot| function_of(slot, types)),
                            )(rows_of_workers(sent))
                        }
                }
            },
;

} // verus!
