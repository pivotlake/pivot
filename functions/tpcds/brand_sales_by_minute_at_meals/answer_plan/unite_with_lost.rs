//! The rows of two chains, where each of them may leave out some of its rows.

use super::kit_lost_rows::{has_all_but, sends_all_but};
use arrow_array::RecordBatch;
use dispatch::RecordBatchOperatorSpec;
use planner::types::Type;
use sql_semantics::facts::arrivals::rows_of_two_chains;
use sql_semantics::pipeline::batch_chain::{BatchOrder, can_be_united};
use sql_semantics::pipeline::chain::{Chain, can_send_each, sends_types};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::operator::union_all;
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

/// Rows that two parts leave out are left out of both parts together.
proof fn both_have_all_but(
    (kept, all): (Rows, Rows),
    (other_kept, other_all): (Rows, Rows),
    is_lost: spec_fn(Row) -> bool,
)
    requires
        has_all_but(kept, all, is_lost),
        has_all_but(other_kept, other_all, is_lost),
    ensures
        has_all_but(union_all(kept, other_kept), union_all(all, other_all), is_lost),
{
    let sent = union_all(kept, other_kept);
    let both = union_all(all, other_all);
    assert forall|row: Row| sent.count(row) <= both.count(row) by {
        assert(kept.count(row) <= all.count(row));
        assert(other_kept.count(row) <= other_all.count(row));
    }
    assert forall|row: Row| both.count(row) > sent.count(row) implies is_lost(row) by {
        assert(all.count(row) > kept.count(row) || other_all.count(row) > other_kept.count(row));
    }
}

/// `union_all` of the rows of two chains that send all but the rows for which `is_lost`.
pub fn unite_rows_with_lost(
    first: RecordBatchOperatorSpec,
    second: RecordBatchOperatorSpec,
    types: &Vec<Type>,
    Ghost(first_rows): Ghost<Rows>,
    Ghost(second_rows): Ghost<Rows>,
    Ghost(is_lost): Ghost<spec_fn(Row) -> bool>,
) -> (all: RecordBatchOperatorSpec)
    requires
        second.worker_count() == first.worker_count(),
        sends_all_but(first, first_rows, is_lost, types@),
        sends_all_but(second, second_rows, is_lost, types@),
    ensures
        all.worker_count() == first.worker_count(),
        sends_all_but(all, union_all(first_rows, second_rows), is_lost, types@),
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
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            all.can_send(sent, true) implies has_all_but(
            rows_of_workers(sent),
            union_all(first_rows, second_rows),
            is_lost,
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
            both_have_all_but(
                (rows_of_workers(sent_by_chain[0]), first_rows),
                (rows_of_workers(sent_by_chain[1]), second_rows),
                is_lost,
            );
        }
    }
    all
}

} // verus!
