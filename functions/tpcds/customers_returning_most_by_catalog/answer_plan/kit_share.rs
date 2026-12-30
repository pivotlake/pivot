//! A chain that several steps of a plan read. It runs once, and each of them gets all its rows.

use super::kit_rows::{same_rows_arrive, sends_exactly, sends_in_order};
use arrow_array::RecordBatch;
use dispatch::RecordBatchOperatorSpec;
use planner::types::Type;
use sql_semantics::pipeline::batch_chain::BatchOrder;
use sql_semantics::pipeline::chain::Chain;
use sql_semantics::pipeline::shared_batches::{SharedBatches, reads_all, share_batches};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::order::Answers;
use sql_semantics::sql::value::Rows;
use vstd::prelude::*;

verus! {

/// Returns `reader_count` chains that each send what `source` sends. The plan that they become
/// a part of has to be run with `run_with_source`, which is what runs the source.
pub fn share_rows(source: RecordBatchOperatorSpec, reader_count: usize) -> (result: (
    Vec<RecordBatchOperatorSpec>,
    SharedBatches,
))
    ensures
        result.0.len() == reader_count,
        result.1.source() == source,
        forall|i: int|
            0 <= i < reader_count ==> {
                &&& (#[trigger] result.0[i]).worker_count() == source.worker_count()
                &&& !result.0[i].is_in_order()
            },
        forall|i: int, rows: Rows, types: Seq<Type>|
            #![trigger result.0[i], sends_exactly(source, rows, types)]
            0 <= i < reader_count && sends_exactly(source, rows, types) ==> sends_exactly(
                result.0[i],
                rows,
                types,
            ),
{
    let result = share_batches(source, reader_count);
    proof {
        assert forall|i: int, rows: Rows, types: Seq<Type>|
            #![trigger result.0[i], sends_exactly(source, rows, types)]
            0 <= i < reader_count && sends_exactly(source, rows, types) implies sends_exactly(
            result.0[i],
            rows,
            types,
        ) by {
            let reader = result.0[i];
            assert(reads_all(reader, result.1));
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                reader.can_send(sent, true) implies rows_of_workers(sent) == rows by {
                let source_sent = choose|source_sent: Seq<Seq<RecordBatch>>|
                    {
                        &&& source_sent.len() == source.worker_count()
                        &&& #[trigger] source.can_send(source_sent, true)
                        &&& sql_semantics::pipeline::channels::arrives_at_any_worker(
                            source_sent,
                            sent,
                            true,
                        )
                    };
                same_rows_arrive(source_sent, sent);
            }
        }
    }
    result
}

/// Runs the shared source together with `chain`, the end of the plan that its readers are a
/// part of. The result sends what `chain` sends.
pub fn run_with_source(shared: SharedBatches, chain: RecordBatchOperatorSpec) -> (both:
    RecordBatchOperatorSpec)
    requires
        chain.worker_count() == shared.source().worker_count(),
    ensures
        both.worker_count() == chain.worker_count(),
        both.is_in_order() == chain.is_in_order(),
        forall|rows: Rows, types: Seq<Type>| #[trigger]
            sends_exactly(chain, rows, types) ==> sends_exactly(both, rows, types),
        forall|answers: Answers, types: Seq<Type>| #[trigger]
            sends_in_order(chain, answers, types) ==> sends_in_order(both, answers, types),
{
    shared.run_with(chain)
}

} // verus!
