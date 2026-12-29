//! The step of a plan that has the rows of two chains: a `union_all`.

use super::kit_rows::sends_exactly;
use arrow_array::RecordBatch;
use dispatch::RecordBatchOperatorSpec;
use planner::types::Type;
use sql_semantics::facts::arrivals::rows_of_two_chains;
use sql_semantics::pipeline::batch_chain::{BatchOrder, can_be_united};
use sql_semantics::pipeline::chain::{Chain, can_send_each, sends_types};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::operator::union_all;
use sql_semantics::sql::value::Rows;
use vstd::prelude::*;

verus! {

/// `union_all(first, second)`: the rows of both chains, whose columns have the same `types`.
/// Both run at the same time, and the batches are in no order.
pub fn unite_rows(
    first: RecordBatchOperatorSpec,
    second: RecordBatchOperatorSpec,
    types: &Vec<Type>,
) -> (all: RecordBatchOperatorSpec)
    requires
        second.worker_count() == first.worker_count(),
        sends_types(first, types@),
        sends_types(second, types@),
    ensures
        all.worker_count() == first.worker_count(),
        !all.is_in_order(),
        sends_types(all, types@),
        forall|first_rows: Rows, second_rows: Rows|
            #![trigger
                sends_exactly(first, first_rows, types@),
                sends_exactly(second, second_rows, types@)
            ]
            sends_exactly(first, first_rows, types@) && sends_exactly(second, second_rows, types@)
                ==> sends_exactly(all, union_all(first_rows, second_rows), types@),
{
    let mut can_have_nulls: Vec<bool> = Vec::with_capacity(types.len());
    for i in 0..types.len()
        invariant
            can_have_nulls.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] can_have_nulls[j],
    {
        can_have_nulls.push(true);
    }
    let others = vec![second];
    let ghost chains = seq![first] + others@;
    proof {
        assert(chains[0] == first && chains[1] == second);
        assert(can_be_united(chains, types@, can_have_nulls@));
    }
    let all = first.union_all(others, can_have_nulls);
    proof {
        assert forall|first_rows: Rows, second_rows: Rows|
            #![trigger
                sends_exactly(first, first_rows, types@),
                sends_exactly(second, second_rows, types@)
            ]
            sends_exactly(first, first_rows, types@) && sends_exactly(
                second,
                second_rows,
                types@,
            ) implies sends_exactly(all, union_all(first_rows, second_rows), types@) by {
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                all.can_send(sent, true) implies rows_of_workers(sent) == union_all(
                first_rows,
                second_rows,
            ) by {
                let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<RecordBatch>>>|
                    {
                        &&& #[trigger] can_send_each(chains, sent_by_chain, true)
                        &&& rows_of_workers(sent) == rows_of_workers(sent_by_chain.flatten_alt())
                    };
                assert(chains[0].can_send(sent_by_chain[0], true));
                assert(chains[1].can_send(sent_by_chain[1], true));
                assert(sent_by_chain =~= seq![sent_by_chain[0], sent_by_chain[1]]);
                rows_of_two_chains(sent_by_chain[0], sent_by_chain[1]);
            }
        }
    }
    all
}

} // verus!
