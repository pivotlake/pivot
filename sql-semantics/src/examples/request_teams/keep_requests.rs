//! Leaves out requests before the join, with the set of ids that the join publishes.

#[cfg(verus_only)]
use crate::facts::added_operators::a_filter_sends_passing_rows;
#[cfg(verus_only)]
use crate::facts::row_bags::{are_passing_positions, passing_positions_select_filter, rows_at};
#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, ColumnValues};
#[cfg(verus_only)]
use crate::pipeline::batch_chain::can_send_batch;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types};
#[cfg(verus_only)]
use crate::pipeline::join::has_value;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::SlabAllocator;
#[cfg(verus_only)]
use crate::pipeline::row_filter::{
    can_filter, can_select, is_selection_of, pick_rows, selected_rows,
};
#[cfg(verus_only)]
use crate::pipeline::slots::{KeySet, KeySetSlot};
#[cfg(verus_only)]
use crate::query::rows_of_workers;
use crate::sql::value::Rows;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use dispatch::RowDelivery;
use dispatch::{
    KeyBitsetSlot, RecordBatchOperatorSpec, RowSelection, SelectionScratch, UnaryResult,
};
#[cfg(verus_only)]
use planner::types::Type;
use std::sync::Arc;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether some service has the id that is in `column` of `request`.
pub open spec fn names_a_service(services: Rows, column: int) -> spec_fn(Row) -> bool {
    |request: Row| has_value(services, 0, request[column])
}

/// Whether `slot` only gets the set of all ids that `services` have.
pub open spec fn gets_all_ids(slot: KeyBitsetSlot, services: Rows) -> bool {
    &&& slot.key_type() == Type::Int64
    &&& forall|has_key: spec_fn(Value) -> bool, id: Value| #[trigger]
        slot.allows(has_key) ==> #[trigger] has_key(id) == has_value(services, 0, id)
}

/// Whether `select` keeps each request that names one of `services`.
#[verifier::prophetic]
spec fn keeps_needed_requests<
    F: FnMut(&RecordBatch, &mut SlabAllocator, &mut SelectionScratch) -> UnaryResult<
        RowSelection,
    >,
>(select: F, services: Rows) -> bool {
    &&& forall|batch: RecordBatch, allocator: &mut SlabAllocator, scratch: &mut SelectionScratch|
        {
            &&& batch.column_types() == seq![Type::Int64, Type::Int64]
            &&& (*scratch).positions.len() == 0
        } ==> #[trigger] select.requires((&batch, allocator, scratch))
    &&& forall|
        batch: RecordBatch,
        allocator: &mut SlabAllocator,
        scratch: &mut SelectionScratch,
        selection: RowSelection,
    | #[trigger]
        select.ensures((&batch, allocator, scratch), Ok(selection)) ==> has_needed_requests(
            batch,
            selection,
            *final(scratch),
            services,
        )
}

spec fn has_needed_requests(
    batch: RecordBatch,
    selection: RowSelection,
    scratch: SelectionScratch,
    services: Rows,
) -> bool {
    let kept = pick_rows(batch.rows(), selection, scratch).to_multiset();
    let requests = batch.rows().to_multiset();
    &&& is_selection_of(selection, scratch, batch.rows().len())
    &&& kept.subset_of(requests)
    &&& requests.filter(names_a_service(services, 0)).subset_of(kept)
}

/// Tells Rust that both have the same type.
spec fn has_type_of<T>(value: T, other: Option<T>) -> bool {
    true
}

/// Leaves out requests, whose service is the first column, if the join has published the ids of
/// all services and theirs is not one of them.
pub fn keep_requests_with_a_service(
    requests: RecordBatchOperatorSpec,
    slot: Arc<KeyBitsetSlot>,
    services: Ghost<Rows>,
) -> (kept: RecordBatchOperatorSpec)
    requires
        sends_types(requests, seq![Type::Int64, Type::Int64]),
        gets_all_ids(*slot, services@),
    ensures
        kept.worker_count() == requests.worker_count(),
        sends_types(kept, seq![Type::Int64, Type::Int64]),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            kept.can_send(sent, is_finished) ==> exists|taken: Seq<Seq<RecordBatch>>|
                {
                    let (all, rows) = (rows_of_workers(taken), rows_of_workers(sent));
                    &&& taken.len() == requests.worker_count()
                    &&& #[trigger] requests.can_send(taken, is_finished)
                    &&& rows.subset_of(all)
                    &&& is_finished ==> all.filter(names_a_service(services@, 0)).subset_of(rows)
                },
{
    let ghost row_types = seq![Type::Int64, Type::Int64];
    let ghost no_select = None;
    let builder = move || -> (select: _)
        ensures
            has_type_of(select, no_select),
            keeps_needed_requests(select, services@),
        {
            let slot = slot.clone();
            let select = move |batch: &RecordBatch,
                  _allocator: &mut SlabAllocator,
                  scratch: &mut SelectionScratch| -> (result: UnaryResult<RowSelection>)
                requires
                    batch.column_types() == seq![Type::Int64, Type::Int64],
                    scratch.positions.len() == 0,
                ensures
                    result matches Ok(selection) ==> has_needed_requests(
                        *batch,
                        selection,
                        *final(scratch),
                        services@,
                    ),
                { select_requests(batch, &slot, scratch, services) };
            assert(has_type_of(select, no_select));
            select
        };
    proof {
        assert forall|batch: RecordBatch| #[trigger] can_send_batch(requests, batch) implies
            batch.column_types() == row_types by {}
        assert(can_filter(requests, builder));
    }
    let kept = requests.filter(builder);
    proof {
        let has_to_keep = names_a_service(services@, 0);
        let can_keep = |request: Row| true;
        assert forall|select, batch: RecordBatch, rows: Seq<Row>|
            {
                &&& #[trigger] builder.ensures((), select)
                &&& can_send_batch(requests, batch)
                &&& #[trigger] can_select(select, batch, rows)
            } implies {
            &&& batch.rows().to_multiset().filter(has_to_keep).subset_of(rows.to_multiset())
            &&& rows.to_multiset().subset_of(batch.rows().to_multiset().filter(can_keep))
        } by {
            selected_rows(select, batch, rows);
            assert(batch.rows().to_multiset().filter(can_keep) =~= batch.rows().to_multiset());
        }
        a_filter_sends_passing_rows(
            kept,
            requests,
            (builder, RowDelivery::Coalesced),
            has_to_keep,
            can_keep,
        );
        assert forall|rows: Rows| #[trigger] rows.filter(can_keep) == rows by {
            assert(rows.filter(can_keep) =~= rows);
        }
    }
    kept
}

/// Selects the requests that name one of `services`, or all if the ids are not known yet.
fn select_requests(
    batch: &RecordBatch,
    slot: &KeyBitsetSlot,
    scratch: &mut SelectionScratch,
    services: Ghost<Rows>,
) -> (result: UnaryResult<RowSelection>)
    requires
        batch.column_types() == seq![Type::Int64, Type::Int64],
        old(scratch).positions.len() == 0,
        gets_all_ids(*slot, services@),
    ensures
        result matches Ok(selection) ==> has_needed_requests(
            *batch,
            selection,
            *final(scratch),
            services@,
        ),
{
    let Some(ids) = slot.get() else {
        proof {
            let requests = batch.rows().to_multiset();
            assert(requests.filter(names_a_service(services@, 0)).subset_of(requests));
        }
        return Ok(RowSelection::All);
    };
    if batch.num_rows() > u32::MAX as usize {
        return Err(create_error("a batch has too many requests"));
    }
    let column = batch.column(0);
    ids.select(column, &mut scratch.positions);
    proof {
        let passes = names_a_service(services@, 0);
        assert(scratch.positions@.skip(0) =~= scratch.positions@);
        assert forall|id: Value| #[trigger] ids.has_key(id) == has_value(services@, 0, id) by {
            let has_key = |key: Value| ids.has_key(key);
            assert(slot.allows(has_key));
            assert(has_key(id) == ids.has_key(id));
        }
        let (positions, rows) = (scratch.positions@, batch.rows());
        assert forall|position: u32| position < rows.len() implies passes(
            #[trigger] rows[position as int],
        ) == ids.has_key(column.values()[position as int]) by {}
        assert forall|i: int| 0 <= i < positions.len() implies 0 <= #[trigger] positions[i]
            < rows.len() && passes(rows[positions[i] as int]) by {
            assert(ids.has_key(column.values()[positions[i] as int]));
        }
        assert(are_passing_positions(positions, rows, passes, rows.len() as int));
        passing_positions_select_filter(positions, rows, passes);
        assert(pick_rows(rows, RowSelection::Indices, *scratch) =~= rows_at(rows, positions));
    }
    Ok(RowSelection::Indices)
}

} // verus!
