//! What dispatch promises about `LIMIT` without an `ORDER BY`.

#[cfg(verus_only)]
use crate::pipeline::batch_chain::BatchOrder;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types};
#[cfg(verus_only)]
use crate::query::{arrive_in_order, rows_of_workers};
#[cfg(verus_only)]
use crate::sql::order::take_rows;
#[cfg(verus_only)]
use crate::sql::value::Row;
#[cfg(verus_only)]
use arrow_array::RecordBatch;
#[cfg(verus_only)]
use dispatch::RecordBatchOperatorSpec;
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// Whether `rows` can be those that a limit collects, once the workers have sent `taken`. It
/// collects at least `needed` rows, or all of them if there are not that many. If the batches are
/// in an order, then it collects the first rows.
pub open spec fn can_collect(
    chain: RecordBatchOperatorSpec,
    taken: Seq<Seq<RecordBatch>>,
    is_all: bool,
    needed: int,
    rows: Seq<Row>,
) -> bool {
    let all = rows_of_workers(taken);
    &&& rows.to_multiset().subset_of(all)
    &&& rows.len() >= needed || is_all && rows.to_multiset() == all
    &&& chain.is_in_order() ==> forall|in_order: Seq<Row>| #[trigger]
        arrive_in_order(taken, in_order) ==> rows.is_prefix_of(in_order)
}

/// Leaves out `offset` rows, and sends at most `row_count` of the others. One worker sends them.
/// The chain does not have to finish for that: the limit stops it once it has enough rows.
pub assume_specification[ RecordBatchOperatorSpec::limit ](
    chain: RecordBatchOperatorSpec,
    row_count: usize,
    offset: usize,
) -> (limited: RecordBatchOperatorSpec)
    ensures
        limited.worker_count() == chain.worker_count(),
        limited.is_in_order() == chain.is_in_order(),
        forall|types: Seq<Type>| #[trigger]
            sends_types(chain, types) ==> #[trigger] sends_types(limited, types),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            limited.can_send(sent, is_finished) ==> {
                &&& sent.len() == chain.worker_count()
                &&& {
                    ||| !is_finished && rows_of_workers(sent).len() == 0
                    ||| exists|taken: Seq<Seq<RecordBatch>>, is_all: bool, rows: Seq<Row>|
                        {
                            &&& taken.len() == chain.worker_count()
                            &&& #[trigger] chain.can_send(taken, is_all)
                            &&& #[trigger] can_collect(
                                chain,
                                taken,
                                is_all,
                                row_count + offset,
                                rows,
                            )
                            &&& sends_page(
                                sent,
                                is_finished,
                                take_rows(rows, row_count as int, offset as int),
                            )
                        }
                }
            },
;

/// Whether one worker sends the rows of `page` in their order, all of them once it `is_finished`.
pub open spec fn sends_page(
    sent: Seq<Seq<RecordBatch>>,
    is_finished: bool,
    page: Seq<Row>,
) -> bool {
    exists|sent_rows: Seq<Row>|
        {
            &&& #[trigger] arrive_in_order(sent, sent_rows)
            &&& sent_rows.is_prefix_of(page)
            &&& is_finished ==> sent_rows == page
        }
}

} // verus!
