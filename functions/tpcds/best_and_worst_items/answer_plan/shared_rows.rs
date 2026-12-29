//! A chain of batches that two steps of a plan read. It runs once, and each of the two gets all
//! its rows.

use arrow_array::RecordBatch;
use dispatch::RecordBatchOperatorSpec;
use planner::types::Type;
use sql_semantics::facts::arrivals::{rows_in, rows_of_workers_are_rows_of_batches};
use sql_semantics::facts::row_bags::fewer_items_have_fewer_rows;
use sql_semantics::pipeline::batch_chain::BatchOrder;
use sql_semantics::pipeline::chain::{Chain, sends_types};
use sql_semantics::pipeline::channels::arrives_at_any_worker;
use sql_semantics::pipeline::shared_batches::{SharedBatches, reads_all, share_batches};
use sql_semantics::query::rows_of_workers;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether `reader` has sent, once it is finished, the rows that `source` has sent by its end,
/// in batches whose columns have the same types.
pub open spec fn sends_rows_of(
    reader: RecordBatchOperatorSpec,
    source: RecordBatchOperatorSpec,
) -> bool {
    &&& reader.worker_count() == source.worker_count()
    &&& forall|types: Seq<Type>| #[trigger]
        sends_types(source, types) ==> #[trigger] sends_types(reader, types)
    &&& forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        reader.can_send(sent, true) ==> exists|source_sent: Seq<Seq<RecordBatch>>|
            {
                &&& #[trigger] source.can_send(source_sent, true)
                &&& rows_of_workers(sent) == rows_of_workers(source_sent)
            }
}

/// A finished chain has brought all rows.
proof fn same_rows_arrive(sent: Seq<Seq<RecordBatch>>, received: Seq<Seq<RecordBatch>>)
    requires
        arrives_at_any_worker(sent, received, true),
    ensures
        rows_of_workers(received) == rows_of_workers(sent),
{
    let (all, all_received) = (sent.flatten_alt(), received.flatten_alt());
    rows_of_workers_are_rows_of_batches(sent);
    rows_of_workers_are_rows_of_batches(received);
    fewer_items_have_fewer_rows(all, all_received, rows_in());
    fewer_items_have_fewer_rows(all_received, all, rows_in());
    assert(rows_of_workers(received) =~= rows_of_workers(sent));
}

/// A chain that reads all batches of a shared one sends its rows.
proof fn a_reader_sends_the_rows_of_its_source(
    reader: RecordBatchOperatorSpec,
    shared: SharedBatches,
)
    requires
        reads_all(reader, shared),
    ensures
        sends_rows_of(reader, shared.source()),
{
    let source = shared.source();
    assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
        reader.can_send(sent, true) implies exists|source_sent: Seq<Seq<RecordBatch>>|
        {
            &&& #[trigger] source.can_send(source_sent, true)
            &&& rows_of_workers(sent) == rows_of_workers(source_sent)
        } by {
        let source_sent = choose|source_sent: Seq<Seq<RecordBatch>>|
            {
                &&& source_sent.len() == source.worker_count()
                &&& #[trigger] source.can_send(source_sent, true)
                &&& arrives_at_any_worker(source_sent, sent, true)
            };
        same_rows_arrive(source_sent, sent);
    }
}

/// Returns two chains that each send the rows that `source` sends. The plan that they become a
/// part of has to be run with `SharedBatches::run_with`, which is what runs the source.
pub fn share_with_two_readers(source: RecordBatchOperatorSpec) -> (result: (
    RecordBatchOperatorSpec,
    RecordBatchOperatorSpec,
    SharedBatches,
))
    ensures
        sends_rows_of(result.0, source),
        sends_rows_of(result.1, source),
        result.2.source() == source,
{
    let (mut readers, shared) = share_batches(source, 2);
    let ghost both = readers@;
    let second = readers.pop().unwrap();
    let first = readers.pop().unwrap();
    proof {
        assert(first == both[0] && second == both[1]);
        a_reader_sends_the_rows_of_its_source(first, shared);
        a_reader_sends_the_rows_of_its_source(second, shared);
    }
    (first, second, shared)
}

} // verus!
