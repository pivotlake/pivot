//! A chain that two parts of the plan read.

use super::kit_rows::sends_exactly;
use super::kit_share::share_rows;
use dispatch::RecordBatchOperatorSpec;
use planner::types::Type;
use sql_semantics::pipeline::chain::Chain;
use sql_semantics::pipeline::shared_batches::SharedBatches;
use sql_semantics::sql::value::Rows;
use vstd::prelude::*;

verus! {

/// Returns two chains that each send what `source` sends. The plan that they become a part of
/// has to be run with `run_with_source`, as for `share_rows`.
pub fn share_with_two(source: RecordBatchOperatorSpec) -> (readers: (
    RecordBatchOperatorSpec,
    RecordBatchOperatorSpec,
    SharedBatches,
))
    ensures
        readers.2.source() == source,
        readers.0.worker_count() == source.worker_count(),
        readers.1.worker_count() == source.worker_count(),
        forall|rows: Rows, types: Seq<Type>| #[trigger]
            sends_exactly(source, rows, types) ==> sends_exactly(readers.0, rows, types)
                && sends_exactly(readers.1, rows, types),
{
    let (mut readers, shared) = share_rows(source, 2);
    let ghost both = readers@;
    let second = readers.pop().unwrap();
    let first = readers.pop().unwrap();
    assert(second == both[1] && first == both[0]);
    (first, second, shared)
}

} // verus!
