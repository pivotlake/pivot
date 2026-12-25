//! Facts about a `GROUP BY` in two parts: every worker computes partial results from the rows
//! it gets, and then the partial results for a group are merged on one worker.

use super::locate_rows::LocatedBatch;
use super::scan_table::rows_in;
use crate::facts::arrivals::{
    a_list_is_part_of_all, all_items_arrive, each_item_is_in_a_list,
    received_items_are_for_the_worker, rows_of_workers_are_rows_of_items,
};
use crate::facts::group_bags::groups_of_workers_add_up;
use crate::facts::row_bags::{
    fewer_items_have_fewer_rows, filtering_each_item_filters_all, find_item_with_row,
    rows_of_items, rows_of_lists, rows_of_one_item_are_among_all, same_rows_of_each,
};
use crate::pipeline::batch::Batch;
use crate::pipeline::chain::{ReturnsToWorker, arrives_at_any_worker, arrives_at_its_worker};
use crate::pipeline::verified_operator::all_rows;
use crate::query::rows_of_workers;
use crate::sql::aggregate::{AggregateFunction, aggregate, evaluate_group_key};
use crate::sql::expression::Expression;
use crate::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The rows of a batch that an operator has to take into account.
pub open spec fn passing_rows_in<B: Batch>(passes: spec_fn(Row) -> bool) -> spec_fn(
    LocatedBatch<B>,
) -> Rows {
    |batch: LocatedBatch<B>| rows_in::<B>()(batch).filter(passes)
}

/// If each worker took the passing rows of its batches into account, then together they did
/// so for all passing rows, whichever worker got which batch.
pub proof fn all_passing_rows_are_used<B: Batch, P>(
    batches: Seq<Seq<LocatedBatch<B>>>,
    received: Seq<Seq<LocatedBatch<B>>>,
    partials: Seq<Seq<P>>,
    rows_used: spec_fn(P) -> Rows,
    passes: spec_fn(Row) -> bool,
)
    requires
        arrives_at_any_worker(batches, received, true),
        partials.len() == received.len(),
        forall|w: int|
            0 <= w < partials.len() ==> rows_of_items(#[trigger] partials[w], rows_used)
                == rows_of_items(received[w], passing_rows_in::<B>(passes)),
    ensures
        rows_of_items(partials.flatten_alt(), rows_used) == rows_of_items(
            batches.flatten_alt(),
            rows_in::<B>(),
        ).filter(passes),
{
    let passing = passing_rows_in::<B>(passes);
    same_rows_of_each(
        partials,
        |items: Seq<P>| rows_of_items(items, rows_used),
        received,
        |items: Seq<LocatedBatch<B>>| rows_of_items(items, passing),
    );
    rows_of_lists(partials, rows_used);
    rows_of_lists(received, passing);
    let (all, all_received) = (batches.flatten_alt(), received.flatten_alt());
    fewer_items_have_fewer_rows(all, all_received, passing);
    fewer_items_have_fewer_rows(all_received, all, passing);
    assert(rows_of_items(all, passing) =~= rows_of_items(all_received, passing));
    filtering_each_item_filters_all(all, rows_in::<B>(), passes);
}

/// Whether a partial result only has groups that the worker it is for merges.
pub open spec fn is_for_its_worker<P: ReturnsToWorker>(
    partial: P,
    rows_used: spec_fn(P) -> Rows,
    worker_of_group: spec_fn(Row) -> int,
    groups: Seq<Expression>,
) -> bool {
    forall|row: Row| #[trigger]
        rows_used(partial).count(row) > 0 ==> worker_of_group(evaluate_group_key(groups, row))
            == partial.worker()
}

/// If each worker merges the partial results that are for it, then together they return the
/// groups of all rows.
pub proof fn merged_results_are_the_groups<B: Batch, P: ReturnsToWorker>(
    partials: Seq<Seq<P>>,
    received: Seq<Seq<P>>,
    answer: Seq<Seq<B>>,
    rows_used: spec_fn(P) -> Rows,
    worker_of_group: spec_fn(Row) -> int,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
)
    requires
        groups.len() > 0,
        forall|w: int, i: int|
            0 <= w < partials.len() && 0 <= i < partials[w].len() ==> {
                &&& 0 <= (#[trigger] partials[w][i]).worker() < partials.len()
                &&& is_for_its_worker(partials[w][i], rows_used, worker_of_group, groups)
            },
        arrives_at_its_worker(partials, received, true),
        answer.len() == received.len(),
        forall|w: int|
            0 <= w < answer.len() ==> all_rows(#[trigger] answer[w]).to_multiset() == aggregate(
                rows_of_items(received[w], rows_used),
                groups,
                functions,
            ),
    ensures
        rows_of_workers(answer) == aggregate(
            rows_of_items(partials.flatten_alt(), rows_used),
            groups,
            functions,
        ),
{
    let all = partials.flatten_alt();
    assert forall|i: int| 0 <= i < all.len() implies {
        &&& 0 <= (#[trigger] all[i]).worker() < partials.len()
        &&& is_for_its_worker(all[i], rows_used, worker_of_group, groups)
    } by {
        each_item_is_in_a_list(partials, i);
    }
    all_items_arrive(partials, received);
    fewer_items_have_fewer_rows(all, received.flatten_alt(), rows_used);
    fewer_items_have_fewer_rows(received.flatten_alt(), all, rows_used);
    assert(rows_of_items(all, rows_used) =~= rows_of_items(received.flatten_alt(), rows_used));
    rows_of_lists(received, rows_used);
    let rows_of_list = |items: Seq<P>| rows_of_items(items, rows_used);
    assert forall|w: int, row: Row|
        0 <= w < received.len() && #[trigger] rows_of_list(received[w]).count(
            row,
        ) > 0 implies worker_of_group(evaluate_group_key(groups, row)) == w by {
        let i = find_item_with_row(received[w], rows_used, row);
        let partial = received[w][i];
        received_items_are_for_the_worker(partials, received, w, true);
        a_list_is_part_of_all(received, w, i);
        assert(all.to_multiset().contains(partial));
        assert(all[all.index_of(partial)] == partial);
    }
    groups_of_workers_add_up(received, rows_of_list, worker_of_group, groups, functions);
    rows_of_workers_are_rows_of_items(answer);
    same_rows_of_each(
        answer,
        |batches: Seq<B>| all_rows(batches).to_multiset(),
        received,
        |items: Seq<P>| aggregate(rows_of_list(items), groups, functions),
    );
}

/// Every row that arrives is one of the rows that were scanned.
pub proof fn received_rows_were_scanned<B: Batch>(
    batches: Seq<Seq<LocatedBatch<B>>>,
    received: Seq<Seq<LocatedBatch<B>>>,
    scanned: Rows,
    w: int,
    i: int,
)
    requires
        arrives_at_any_worker(batches, received, false),
        rows_of_items(batches.flatten_alt(), rows_in::<B>()).subset_of(scanned),
        0 <= w < received.len(),
        0 <= i < received[w].len(),
    ensures
        forall|j: int|
            0 <= j < received[w][i].batch.rows().len() ==> scanned.count(
                #[trigger] received[w][i].batch.rows()[j],
            ) > 0,
{
    let located = received[w][i];
    let all = batches.flatten_alt();
    a_list_is_part_of_all(received, w, i);
    assert(all.to_multiset().contains(located));
    rows_of_one_item_are_among_all(all, all.index_of(located), rows_in::<B>());
    let rows = located.batch.rows();
    assert forall|j: int| 0 <= j < rows.len() implies scanned.count(#[trigger] rows[j]) > 0 by {
        assert(rows.to_multiset().count(rows[j]) > 0);
    }
}

} // verus!
