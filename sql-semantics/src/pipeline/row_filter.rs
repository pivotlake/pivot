//! What dispatch promises about its filter, which runs a closure to find out which rows to keep.
//!
//! A proof says with a `can_select` which rows the closure can keep, and calls `selected_rows`
//! to use what the closure ensures.

#[cfg(verus_only)]
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch_chain::{BatchOrder, adds_operator, are_built_by, can_send_batch};
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types};
#[cfg(verus_only)]
use crate::pipeline::operator::{OperatorDefinition, Taken, all_rows, items_sent, items_taken};
#[cfg(verus_only)]
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::sql::value::Row;
#[cfg(verus_only)]
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use dispatch::{RecordBatchOperatorSpec, UnaryResult};
use dispatch::{RowDelivery, RowSelection, SelectionScratch};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
pub struct ExSelectionScratch(SelectionScratch);

#[verifier::external_type_specification]
pub struct ExRowSelection(RowSelection);

/// `Immediate` sends the rows of each batch at once. `Coalesced` collects them for larger
/// batches, and does not keep their order.
#[verifier::external_type_specification]
pub struct ExRowDelivery(RowDelivery);

/// Whether `mask_words` has the bit of row `row`.
pub open spec fn has_bit(mask_words: Seq<u64>, row: int) -> bool {
    (mask_words[row / 64] >> ((row % 64) as u64)) & 1u64 == 1u64
}

/// Whether a filter can use `selection` for a batch with `row_count` rows.
pub open spec fn is_selection_of(
    selection: RowSelection,
    scratch: SelectionScratch,
    row_count: nat,
) -> bool {
    match selection {
        RowSelection::All => true,
        RowSelection::Indices => {
            let positions = scratch.positions@;
            &&& forall|i: int| 0 <= i < positions.len() ==> #[trigger] positions[i] < row_count
            &&& forall|i: int, j: int|
                0 <= i < j < positions.len() ==> #[trigger] positions[i] < #[trigger] positions[j]
        },
        RowSelection::Mask => scratch.mask_words.len() == (row_count + 63) / 64,
    }
}

/// Those of `rows` that are selected.
pub open spec fn pick_rows(
    rows: Seq<Row>,
    selection: RowSelection,
    scratch: SelectionScratch,
) -> Seq<Row> {
    match selection {
        RowSelection::All => rows,
        RowSelection::Indices => scratch.positions@.map_values(
            |position: u32| rows[position as int],
        ),
        RowSelection::Mask => Seq::new(rows.len(), |i: int| i).filter(
            |i: int| has_bit(scratch.mask_words@, i),
        ).map_values(|i: int| rows[i]),
    }
}

/// Whether `select` can keep `rows` of `batch`.
pub uninterp spec fn can_select<F>(select: F, batch: RecordBatch, rows: Seq<Row>) -> bool;

pub axiom fn selected_rows<
    F: FnMut(&RecordBatch, &mut SlabAllocator, &mut SelectionScratch) -> UnaryResult<
        RowSelection,
    >,
>(select: F, batch: RecordBatch, rows: Seq<Row>)
    requires
        can_select(select, batch, rows),
    ensures
        exists|
            allocator: &mut SlabAllocator,
            scratch: &mut SelectionScratch,
            selection: RowSelection,
        |
            {
                &&& (*scratch).positions.len() == 0
                &&& #[trigger] select.ensures((&batch, allocator, scratch), Ok(selection))
                &&& rows == pick_rows(batch.rows(), selection, *final(scratch))
            },
;

/// Whether `selected` has the rows that `select` kept of each batch. While the filter is not
/// finished, those of the last batch can be missing.
pub open spec fn are_selected<F>(
    select: F,
    batches: Seq<RecordBatch>,
    selected: Seq<Seq<Row>>,
    is_finished: bool,
) -> bool {
    &&& selected.len() == batches.len() || !is_finished && selected.len() == batches.len() - 1
    &&& forall|i: int|
        0 <= i < selected.len() ==> can_select(select, batches[i], #[trigger] selected[i])
}

/// Sends the rows that `select` keeps.
pub open spec fn sends_selected_rows<F>(
    select: F,
    delivery: RowDelivery,
) -> OperatorDefinition<RecordBatch, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, batch: RecordBatch| true,
        allows: |history: Seq<Taken<RecordBatch, RecordBatch>>, is_finished: bool|
            exists|selected: Seq<Seq<Row>>|
                {
                    let sent = all_rows(items_sent(history));
                    let all = selected.flatten_alt();
                    &&& #[trigger] are_selected(
                        select,
                        items_taken(history),
                        selected,
                        is_finished,
                    )
                    &&& match delivery {
                        RowDelivery::Immediate => {
                            &&& sent.is_prefix_of(all)
                            &&& is_finished ==> sent == all
                        },
                        RowDelivery::Coalesced => {
                            &&& sent.to_multiset().subset_of(all.to_multiset())
                            &&& is_finished ==> sent.to_multiset() == all.to_multiset()
                        },
                    }
                },
    }
}

/// Whether the closures of `builder` can be called for each batch of `chain`, and return
/// something that a filter can use.
#[verifier::prophetic]
pub open spec fn can_filter<
    F: FnMut(&RecordBatch, &mut SlabAllocator, &mut SelectionScratch) -> UnaryResult<
        RowSelection,
    >,
    FB: Fn() -> F,
>(chain: RecordBatchOperatorSpec, builder: FB) -> bool {
    &&& builder.requires(())
    &&& forall|
        select: F,
        batch: RecordBatch,
        allocator: &mut SlabAllocator,
        scratch: &mut SelectionScratch,
    |
        {
            &&& #[trigger] builder.ensures((), select)
            &&& can_send_batch(chain, batch)
            &&& (*scratch).positions.len() == 0
        } ==> #[trigger] select.requires((&batch, allocator, scratch))
    &&& forall|
        select: F,
        batch: RecordBatch,
        allocator: &mut SlabAllocator,
        scratch: &mut SelectionScratch,
        selection: RowSelection,
    |
        {
            &&& #[trigger] builder.ensures((), select)
            &&& can_send_batch(chain, batch)
            &&& (*scratch).positions.len() == 0
            &&& #[trigger] select.ensures((&batch, allocator, scratch), Ok(selection))
        } ==> is_selection_of(selection, *final(scratch), batch.rows().len())
}

/// Whether `filtered` sends the rows of `chain` that the closures of `builder` keep. It calls
/// `builder` once for each worker.
#[verifier::prophetic]
pub open spec fn sends_filtered<
    F: FnMut(&RecordBatch, &mut SlabAllocator, &mut SelectionScratch) -> UnaryResult<
        RowSelection,
    >,
    FB: Fn() -> F,
>(
    filtered: RecordBatchOperatorSpec,
    chain: RecordBatchOperatorSpec,
    builder: FB,
    delivery: RowDelivery,
) -> bool {
    &&& filtered.is_in_order() == chain.is_in_order()
    &&& forall|types: Seq<Type>| #[trigger]
        sends_types(chain, types) ==> #[trigger] sends_types(filtered, types)
    &&& exists|selects: Seq<F>|
        {
            &&& #[trigger] are_built_by(selects, builder, chain.worker_count())
            &&& adds_operator(
                filtered,
                chain,
                selects.map_values(|select: F| sends_selected_rows(select, delivery)),
            )
        }
}

pub assume_specification<
    F: FnMut(&RecordBatch, &mut SlabAllocator, &mut SelectionScratch) -> UnaryResult<
        RowSelection,
    > + Send + 'static,
    FB: Fn() -> F,
>[ RecordBatchOperatorSpec::filter::<F, FB> ](
    chain: RecordBatchOperatorSpec,
    builder: FB,
) -> (filtered: RecordBatchOperatorSpec)
    requires
        can_filter(chain, builder),
    ensures
        sends_filtered(filtered, chain, builder, RowDelivery::Coalesced),
;

pub assume_specification<
    F: FnMut(&RecordBatch, &mut SlabAllocator, &mut SelectionScratch) -> UnaryResult<
        RowSelection,
    > + Send + 'static,
    FB: Fn() -> F,
>[ RecordBatchOperatorSpec::filter_with_delivery::<F, FB> ](
    chain: RecordBatchOperatorSpec,
    builder: FB,
    delivery: RowDelivery,
) -> (filtered: RecordBatchOperatorSpec)
    requires
        can_filter(chain, builder),
    ensures
        sends_filtered(filtered, chain, builder, delivery),
;

} // verus!
