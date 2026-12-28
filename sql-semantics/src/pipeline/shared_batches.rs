//! Chains that all get every batch of another one, which runs only once. Dispatch calls this a
//! CTE, as that is what it is for.
//!
//! Dispatch gives the batches to its chains by a number that the caller picks. Nothing there says
//! that two callers pick different ones, or which chain the batches will come from. So
//! [`share_batches`] picks the number, and remembers the chain.

#[cfg(verus_only)]
use crate::pipeline::batch_chain::BatchOrder;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types};
#[cfg(verus_only)]
use crate::pipeline::channels::arrives_at_any_worker;
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use dispatch::RecordBatchOperatorSpec;
#[cfg(verus_only)]
use planner::types::Type;
use std::sync::atomic::{AtomicUsize, Ordering};
use vstd::prelude::*;

/// The number for the next chain that is shared.
#[cfg(not(verus_only))]
static NEXT_NUMBER: AtomicUsize = AtomicUsize::new(0);

verus! {

/// A chain whose batches several others get. It has to run with the chain that they became.
#[verifier::external_body]
pub struct SharedBatches {
    source: RecordBatchOperatorSpec,
    number: usize,
    reader_count: usize,
}

impl SharedBatches {
    pub uninterp spec fn source(&self) -> RecordBatchOperatorSpec;

    /// What the workers have sent when the source is finished.
    pub uninterp spec fn sent(&self) -> Seq<Seq<RecordBatch>>;

    /// Runs the source together with `chain`, which all of the readers have to be a part of.
    /// Otherwise it panics.
    #[verifier::external_body]
    pub fn run_with(self, chain: RecordBatchOperatorSpec) -> (both: RecordBatchOperatorSpec)
        requires
            chain.worker_count() == self.source().worker_count(),
        ensures
            both.worker_count() == chain.worker_count(),
            both.is_in_order() == chain.is_in_order(),
            forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
                both.can_send(sent, is_finished) == chain.can_send(sent, is_finished),
    {
        chain.with_cte(self.source, self.number, self.reader_count)
    }
}

/// Whether `reader` sends every batch of the source, each one from any worker.
pub open spec fn reads_all(reader: RecordBatchOperatorSpec, shared: SharedBatches) -> bool {
    let source = shared.source();
    &&& reader.worker_count() == source.worker_count()
    &&& !reader.is_in_order()
    &&& forall|types: Seq<Type>| #[trigger]
        sends_types(source, types) ==> #[trigger] sends_types(reader, types)
    &&& forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
        reader.can_send(sent, is_finished) ==> exists|source_sent: Seq<Seq<RecordBatch>>|
            {
                &&& source_sent.len() == source.worker_count()
                &&& #[trigger] source.can_send(source_sent, is_finished)
                &&& arrives_at_any_worker(source_sent, sent, is_finished)
                // They all read the same batches, even if the source could send different ones.
                &&& is_finished ==> source_sent == shared.sent()
            }
}

/// Creates `reader_count` chains that each send every batch of `source`. They never finish if the
/// source does not run with them.
#[verifier::external_body]
pub fn share_batches(source: RecordBatchOperatorSpec, reader_count: usize) -> (result: (
    Vec<RecordBatchOperatorSpec>,
    SharedBatches,
))
    ensures
        result.0.len() == reader_count,
        result.1.source() == source,
        forall|i: int| 0 <= i < reader_count ==> reads_all(#[trigger] result.0[i], result.1),
{
    trusted_body!(
        {
            let number = NEXT_NUMBER.fetch_add(1, Ordering::Relaxed);
            let readers = (0..reader_count).map(
                |_| RecordBatchOperatorSpec::cte_scan(source.dispatcher(), number),
            ).collect();
            (readers, SharedBatches { source, number, reader_count })
        }
    )
}

} // verus!
