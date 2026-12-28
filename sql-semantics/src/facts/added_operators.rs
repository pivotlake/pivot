//! Facts about the operators that dispatch adds to a chain of batches and that call a closure for
//! each batch, like its filter.

use crate::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, rows_in, rows_of_one, rows_of_two_lists,
    rows_of_workers_are_rows_of_batches, rows_of_workers_are_rows_of_items,
    taking_in_and_sending_goes_on,
};
use crate::facts::row_bags::{
    fewer_items_have_fewer_rows, fewer_rows_of_each, filtering_each_item_filters_all,
    rows_of_items, rows_of_lists,
};
use crate::pipeline::batch::Batch;
use crate::pipeline::batch_chain::{
    BatchOrder, adds_operator, are_built_by, can_bring, can_send_batch,
};
use crate::pipeline::chain::{Chain, operator_can_send, operators_can_send};
use crate::pipeline::channels::{
    arrives_at_any_worker, arrives_at_one_worker, is_merged_from, items_from,
};
use crate::pipeline::map::{can_return, sends_results};
use crate::pipeline::operator::{OperatorDefinition, Taken, all_rows, items_sent, items_taken};
use crate::pipeline::ring_memory::SlabAllocator;
use crate::pipeline::row_filter::{are_selected, can_select, sends_filtered, sends_selected_rows};
use crate::query::{arrive_in_order, rows_of_workers};
use crate::sql::value::{Row, Rows};
use arrow_array::RecordBatch;
use dispatch::{RecordBatchOperatorSpec, RowDelivery, RowSelection, SelectionScratch, UnaryResult};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether `rows` are only among those that `most` says for each batch of `taken`, and have those
/// that `least` says once it `is_finished`.
pub open spec fn are_rows_of(
    rows: Rows,
    taken: Seq<RecordBatch>,
    least: spec_fn(RecordBatch) -> Rows,
    most: spec_fn(RecordBatch) -> Rows,
    is_finished: bool,
) -> bool {
    &&& rows.subset_of(rows_of_items(taken, most))
    &&& is_finished ==> rows_of_items(taken, least).subset_of(rows)
}

/// What each worker sends for its batches, all workers together send for all batches.
pub proof fn all_workers_send_rows_of(
    next: RecordBatchOperatorSpec,
    chain: RecordBatchOperatorSpec,
    definitions: Seq<OperatorDefinition<RecordBatch, RecordBatch>>,
    least: spec_fn(RecordBatch) -> Rows,
    most: spec_fn(RecordBatch) -> Rows,
)
    requires
        adds_operator(next, chain, definitions),
        forall|w: int, taken: Seq<RecordBatch>, sent: Seq<RecordBatch>, is_finished: bool|
            {
                &&& 0 <= w < definitions.len()
                &&& forall|i: int|
                    0 <= i < taken.len() ==> can_send_batch(chain, #[trigger] taken[i])
                &&& #[trigger] operator_can_send(definitions[w], taken, sent, is_finished)
            } ==> are_rows_of(all_rows(sent).to_multiset(), taken, least, most, is_finished),
    ensures
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            next.can_send(sent, is_finished) ==> exists|taken: Seq<Seq<RecordBatch>>|
                {
                    &&& taken.len() == chain.worker_count()
                    &&& #[trigger] chain.can_send(taken, is_finished)
                    &&& are_rows_of(
                        rows_of_workers(sent),
                        taken.flatten_alt(),
                        least,
                        most,
                        is_finished,
                    )
                },
{
    assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
        next.can_send(sent, is_finished) implies exists|taken: Seq<Seq<RecordBatch>>|
        {
            &&& taken.len() == chain.worker_count()
            &&& #[trigger] chain.can_send(taken, is_finished)
            &&& are_rows_of(rows_of_workers(sent), taken.flatten_alt(), least, most, is_finished)
        } by {
        let (taken, received) = choose|
            taken: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
        |
            {
                &&& taken.len() == chain.worker_count()
                &&& #[trigger] chain.can_send(taken, is_finished)
                &&& #[trigger] can_bring(chain, taken, received, is_finished)
                &&& operators_can_send(definitions, received, sent, is_finished)
            };
        let (all, all_received) = (taken.flatten_alt(), received.flatten_alt());
        let rows_sent = |batches: Seq<RecordBatch>| all_rows(batches).to_multiset();
        let least_received = |batches: Seq<RecordBatch>| rows_of_items(batches, least);
        let most_received = |batches: Seq<RecordBatch>| rows_of_items(batches, most);
        assert forall|w: int| 0 <= w < sent.len() implies are_rows_of(
            rows_sent(#[trigger] sent[w]),
            received[w],
            least,
            most,
            is_finished,
        ) by {
            assert forall|i: int| 0 <= i < received[w].len() implies can_send_batch(
                chain,
                #[trigger] received[w][i],
            ) by {
                a_received_batch_was_sent(chain, taken, received, is_finished, w, i);
            }
            assert(operator_can_send(definitions[w], received[w], sent[w], is_finished));
        }
        rows_of_workers_are_rows_of_items(sent);
        rows_of_lists(received, most);
        fewer_rows_of_each(sent, rows_sent, received, most_received);
        fewer_items_have_fewer_rows(all_received, all, most);
        if is_finished {
            assert forall|w: int| 0 <= w < received.len() implies least_received(
                #[trigger] received[w],
            ).subset_of(rows_sent(sent[w])) by {
                assert(are_rows_of(rows_sent(sent[w]), received[w], least, most, is_finished));
            }
            rows_of_lists(received, least);
            fewer_rows_of_each(received, least_received, sent, rows_sent);
            fewer_items_have_fewer_rows(all, all_received, least);
        }
    }
}

/// A batch that some worker received is one that the chain sent.
pub proof fn a_received_batch_was_sent(
    chain: RecordBatchOperatorSpec,
    sent: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    is_finished: bool,
    w: int,
    i: int,
)
    requires
        sent.len() == chain.worker_count(),
        chain.can_send(sent, is_finished),
        arrives_at_any_worker(sent, received, is_finished),
        0 <= w < received.len(),
        0 <= i < received[w].len(),
    ensures
        can_send_batch(chain, received[w][i]),
{
    let all = sent.flatten_alt();
    let batch = received[w][i];
    a_list_is_part_of_all(received, w, i);
    assert(received.flatten_alt().to_multiset().contains(batch));
    assert(all.to_multiset().contains(batch));
    each_item_is_in_a_list(sent, all.index_of(batch));
}

/// If the closures of a filter only keep rows that it `can_keep`, and all that it `has_to_keep`,
/// then the filter does the same for all batches.
pub proof fn a_filter_sends_passing_rows<
    F: FnMut(&RecordBatch, &mut SlabAllocator, &mut SelectionScratch) -> UnaryResult<
        RowSelection,
    >,
    FB: Fn() -> F,
>(
    filtered: RecordBatchOperatorSpec,
    chain: RecordBatchOperatorSpec,
    (builder, delivery): (FB, RowDelivery),
    has_to_keep: spec_fn(Row) -> bool,
    can_keep: spec_fn(Row) -> bool,
)
    requires
        sends_filtered(filtered, chain, builder, delivery),
        forall|select: F, batch: RecordBatch, rows: Seq<Row>|
            {
                &&& #[trigger] builder.ensures((), select)
                &&& can_send_batch(chain, batch)
                &&& #[trigger] can_select(select, batch, rows)
            } ==> {
                &&& batch.rows().to_multiset().filter(has_to_keep).subset_of(rows.to_multiset())
                &&& rows.to_multiset().subset_of(batch.rows().to_multiset().filter(can_keep))
            },
    ensures
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            filtered.can_send(sent, is_finished) ==> exists|taken: Seq<Seq<RecordBatch>>|
                {
                    let (rows, kept) = (rows_of_workers(taken), rows_of_workers(sent));
                    &&& taken.len() == chain.worker_count()
                    &&& #[trigger] chain.can_send(taken, is_finished)
                    &&& kept.subset_of(rows.filter(can_keep))
                    &&& is_finished ==> rows.filter(has_to_keep).subset_of(kept)
                },
{
    let least = |batch: RecordBatch| rows_in()(batch).filter(has_to_keep);
    let most = |batch: RecordBatch| rows_in()(batch).filter(can_keep);
    let selects = choose|selects: Seq<F>|
        {
            &&& #[trigger] are_built_by(selects, builder, chain.worker_count())
            &&& adds_operator(
                filtered,
                chain,
                selects.map_values(|select: F| sends_selected_rows(select, delivery)),
            )
        };
    let definitions = selects.map_values(|select: F| sends_selected_rows(select, delivery));
    assert forall|w: int, taken: Seq<RecordBatch>, sent: Seq<RecordBatch>, is_finished: bool|
        {
            &&& 0 <= w < definitions.len()
            &&& forall|i: int| 0 <= i < taken.len() ==> can_send_batch(chain, #[trigger] taken[i])
            &&& #[trigger] operator_can_send(definitions[w], taken, sent, is_finished)
        } implies are_rows_of(all_rows(sent).to_multiset(), taken, least, most, is_finished) by {
        let select = selects[w];
        assert(builder.ensures((), select));
        assert(forall|batch: RecordBatch, rows: Seq<Row>|
            can_send_batch(chain, batch) && #[trigger] can_select(select, batch, rows) ==> {
                &&& least(batch).subset_of(rows.to_multiset())
                &&& rows.to_multiset().subset_of(most(batch))
            });
        one_filter_sends_passing_rows((select, delivery), taken, sent, is_finished, least, most);
    }
    all_workers_send_rows_of(filtered, chain, definitions, least, most);
    assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
        filtered.can_send(sent, is_finished) implies exists|taken: Seq<Seq<RecordBatch>>|
        {
            let (rows, kept) = (rows_of_workers(taken), rows_of_workers(sent));
            &&& taken.len() == chain.worker_count()
            &&& #[trigger] chain.can_send(taken, is_finished)
            &&& kept.subset_of(rows.filter(can_keep))
            &&& is_finished ==> rows.filter(has_to_keep).subset_of(kept)
        } by {
        let taken = choose|taken: Seq<Seq<RecordBatch>>|
            {
                &&& taken.len() == chain.worker_count()
                &&& #[trigger] chain.can_send(taken, is_finished)
                &&& are_rows_of(
                    rows_of_workers(sent),
                    taken.flatten_alt(),
                    least,
                    most,
                    is_finished,
                )
            };
        rows_of_workers_are_rows_of_batches(taken);
        filtering_each_item_filters_all(taken.flatten_alt(), rows_in(), has_to_keep);
        filtering_each_item_filters_all(taken.flatten_alt(), rows_in(), can_keep);
        assert(chain.can_send(taken, is_finished));
    }
}

/// The same for the filter of one worker.
proof fn one_filter_sends_passing_rows<F>(
    (select, delivery): (F, RowDelivery),
    taken: Seq<RecordBatch>,
    sent: Seq<RecordBatch>,
    is_finished: bool,
    least: spec_fn(RecordBatch) -> Rows,
    most: spec_fn(RecordBatch) -> Rows,
)
    requires
        operator_can_send(sends_selected_rows(select, delivery), taken, sent, is_finished),
        forall|i: int, rows: Seq<Row>|
            0 <= i < taken.len() && #[trigger] can_select(select, taken[i], rows) ==> {
                &&& least(taken[i]).subset_of(rows.to_multiset())
                &&& rows.to_multiset().subset_of(most(taken[i]))
            },
    ensures
        are_rows_of(all_rows(sent).to_multiset(), taken, least, most, is_finished),
{
    let history = choose|history: Seq<Taken<RecordBatch, RecordBatch>>|
        {
            &&& #[trigger] (sends_selected_rows(select, delivery).allows)(history, is_finished)
            &&& items_taken(history) == taken
            &&& items_sent(history) == sent
        };
    let selected = choose|selected: Seq<Seq<Row>>|
        {
            let all = selected.flatten_alt();
            &&& #[trigger] are_selected(select, taken, selected, is_finished)
            &&& match delivery {
                RowDelivery::Immediate => {
                    &&& all_rows(sent).is_prefix_of(all)
                    &&& is_finished ==> all_rows(sent) == all
                },
                RowDelivery::Coalesced => {
                    &&& all_rows(sent).to_multiset().subset_of(all.to_multiset())
                    &&& is_finished ==> all_rows(sent).to_multiset() == all.to_multiset()
                },
            }
        };
    if delivery is Immediate {
        the_first_items_are_among_all(all_rows(sent), selected.flatten_alt());
    }
    let done = taken.take(selected.len() as int);
    let rows_in_list = |rows: Seq<Row>| rows.to_multiset();
    assert forall|i: int| 0 <= i < selected.len() implies {
        &&& least(done[i]).subset_of((#[trigger] selected[i]).to_multiset())
        &&& selected[i].to_multiset().subset_of(most(done[i]))
    } by {
        assert(can_select(select, taken[i], selected[i]));
    }
    rows_of_flattened_lists(selected);
    fewer_rows_of_each(selected, rows_in_list, done, most);
    the_first_items_are_among_all(done, taken);
    fewer_items_have_fewer_rows(done, taken, most);
    if is_finished {
        assert(done =~= taken);
        fewer_rows_of_each(done, least, selected, rows_in_list);
    }
}

pub proof fn the_first_items_are_among_all<T>(first: Seq<T>, all: Seq<T>)
    requires
        first.is_prefix_of(all),
    ensures
        first.to_multiset().subset_of(all.to_multiset()),
{
    let rest = all.skip(first.len() as int);
    assert(all =~= first + rest);
    vstd::seq_lib::lemma_multiset_commutative(first, rest);
}

pub proof fn rows_of_flattened_lists(lists: Seq<Seq<Row>>)
    ensures
        lists.flatten_alt().to_multiset() == rows_of_items(
            lists,
            |rows: Seq<Row>| rows.to_multiset(),
        ),
    decreases lists.len(),
{
    if lists.len() == 0 {
        assert(lists.flatten_alt() =~= Seq::empty());
        assert(lists.flatten_alt().to_multiset() =~= Multiset::empty());
    } else {
        rows_of_flattened_lists(lists.drop_last());
        vstd::seq_lib::lemma_multiset_commutative(lists.drop_last().flatten_alt(), lists.last());
    }
}

/// If a closure changes each row by itself, and the batches were in an order, then what the
/// closures return is in the same order.
pub proof fn mapped_rows_stay_in_order<F>(
    mapped: RecordBatchOperatorSpec,
    chain: RecordBatchOperatorSpec,
    functions: Seq<F>,
    map: spec_fn(Row) -> Row,
)
    requires
        chain.is_in_order(),
        functions.len() == chain.worker_count(),
        adds_operator(
            mapped,
            chain,
            functions.map_values(|function: F| sends_results(function)),
        ),
        forall|w: int, batch: RecordBatch, result: RecordBatch|
            0 <= w < functions.len() && can_send_batch(chain, batch) && #[trigger] can_return(
                functions[w],
                batch,
                result,
            ) ==> result.rows() == batch.rows().map_values(map),
    ensures
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            mapped.can_send(sent, is_finished) ==> exists|taken: Seq<Seq<RecordBatch>>|
                {
                    &&& taken.len() == chain.worker_count()
                    &&& #[trigger] chain.can_send(taken, is_finished)
                    &&& forall|rows: Seq<Row>| #[trigger]
                        arrive_in_order(taken, rows) ==> first_arrive_in_order(
                            sent,
                            rows.map_values(map),
                            is_finished,
                        )
                },
{
    let definitions = functions.map_values(
        |function: F| sends_results::<RecordBatch, RecordBatch, F>(function),
    );
    assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
        mapped.can_send(sent, is_finished) implies exists|taken: Seq<Seq<RecordBatch>>|
        {
            &&& taken.len() == chain.worker_count()
            &&& #[trigger] chain.can_send(taken, is_finished)
            &&& forall|rows: Seq<Row>| #[trigger]
                arrive_in_order(taken, rows) ==> first_arrive_in_order(
                    sent,
                    rows.map_values(map),
                    is_finished,
                )
        } by {
        let (taken, received) = choose|
            taken: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
        |
            {
                &&& taken.len() == chain.worker_count()
                &&& #[trigger] chain.can_send(taken, is_finished)
                &&& #[trigger] can_bring(chain, taken, received, is_finished)
                &&& operators_can_send(definitions, received, sent, is_finished)
            };
        assert forall|w: int| 0 <= w < sent.len() implies {
            let mapped_rows = all_rows(received[w]).map_values(map);
            &&& all_rows(#[trigger] sent[w]).is_prefix_of(mapped_rows)
            &&& is_finished ==> all_rows(sent[w]) == mapped_rows
        } by {
            assert(operator_can_send(definitions[w], received[w], sent[w], is_finished));
            let history = choose|history: Seq<Taken<RecordBatch, RecordBatch>>|
                {
                    &&& #[trigger] (definitions[w].allows)(history, is_finished)
                    &&& items_taken(history) == received[w]
                    &&& items_sent(history) == sent[w]
                };
            assert forall|i: int| 0 <= i < history.len() implies {
                let Taken { item, sent } = #[trigger] history[i];
                ||| all_rows(sent) == item.rows().map_values(map)
                ||| !is_finished && i == history.len() - 1 && sent.len() == 0
            } by {
                assert(items_taken(history)[i] == history[i].item);
                a_received_batch_was_sent(chain, taken, received, is_finished, w, i);
                if history[i].sent.len() == 1 {
                    assert(history[i].sent =~= seq![history[i].sent[0]]);
                    rows_of_one(history[i].sent[0]);
                }
            }
            first_rows_are_mapped(history, map, is_finished);
        }
        assert forall|rows: Seq<Row>| #[trigger] arrive_in_order(taken, rows) implies
            first_arrive_in_order(sent, rows.map_values(map), is_finished) by {
            let worker = batches_stay_in_order(taken, received, rows, is_finished);
            let (first, output) = (all_rows(sent[worker]), rows.map_values(map));
            assert(first.is_prefix_of(all_rows(received[worker]).map_values(map)));
            assert(first =~= output.take(first.len() as int));
            assert(arrive_in_order(sent, first)) by {
                assert forall|other: int| 0 <= other < sent.len() && other != worker implies
                    all_rows(#[trigger] sent[other]).len() == 0 by {
                    assert(all_rows(received[other]).len() == 0);
                }
            }
        }
    }
}

/// Whether the first rows of `output` have arrived in their order, all of them once it
/// `is_finished`.
pub open spec fn first_arrive_in_order(
    sent: Seq<Seq<RecordBatch>>,
    output: Seq<Row>,
    is_finished: bool,
) -> bool {
    exists|first: Seq<Row>|
        {
            &&& #[trigger] arrive_in_order(sent, first)
            &&& first.is_prefix_of(output)
            &&& is_finished ==> first == output
        }
}

/// Of batches that are in an order, one worker gets the first, in that order.
pub proof fn batches_stay_in_order(
    taken: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    rows: Seq<Row>,
    is_finished: bool,
) -> (worker: int)
    requires
        exists|worker: int| #[trigger]
            arrives_at_one_worker(taken, received, worker, is_finished),
        arrive_in_order(taken, rows),
    ensures
        0 <= worker < received.len(),
        all_rows(received[worker]).is_prefix_of(rows),
        is_finished ==> all_rows(received[worker]) == rows,
        forall|other: int|
            0 <= other < received.len() && other != worker ==> all_rows(
                #[trigger] received[other],
            ).len() == 0,
{
    let worker = choose|worker: int| #[trigger]
        arrives_at_one_worker(taken, received, worker, is_finished);
    let sender = choose|sender: int|
        0 <= sender < taken.len() && rows == all_rows(#[trigger] taken[sender]) && forall|
            other: int,
        |
            0 <= other < taken.len() && other != sender ==> all_rows(#[trigger] taken[other]).len()
                == 0;
    let merged = received[worker];
    let sources = choose|sources: Seq<int>| #[trigger]
        is_merged_from(merged, taken, sources, is_finished);
    assert forall|i: int| 0 <= i < merged.len() && sources[i] != sender implies (
    #[trigger] merged[i]).rows().len() == 0 by {
        let source = sources[i];
        let k = find_among_its_own(merged, sources, i);
        assert(items_from(merged, sources, source).is_prefix_of(taken[source]));
        a_batch_has_no_more_rows(taken[source], k);
    }
    other_batches_add_no_rows(merged, sources, sender);
    let own = items_from(merged, sources, sender);
    assert(own.is_prefix_of(taken[sender]));
    let rest = taken[sender].skip(own.len() as int);
    assert(taken[sender] =~= own + rest);
    rows_of_two_lists(own, rest);
    worker
}

/// Item `i` is one of those from its list.
proof fn find_among_its_own<T>(merged: Seq<T>, sources: Seq<int>, i: int) -> (k: int)
    requires
        merged.len() == sources.len(),
        0 <= i < merged.len(),
    ensures
        0 <= k < items_from(merged, sources, sources[i]).len(),
        items_from(merged, sources, sources[i])[k] == merged[i],
    decreases merged.len(),
{
    let own = items_from(merged, sources, sources[i]);
    if i == merged.len() - 1 {
        own.len() - 1
    } else {
        items_from_the_first(merged, sources, sources[i]);
        find_among_its_own(merged.drop_last(), sources.drop_last(), i)
    }
}

/// Only the sources of the items themselves matter.
proof fn items_from_the_first<T>(merged: Seq<T>, sources: Seq<int>, l: int)
    requires
        merged.len() == sources.len() > 0,
    ensures
        items_from(merged.drop_last(), sources, l) == items_from(
            merged.drop_last(),
            sources.drop_last(),
            l,
        ),
{
    only_own_sources_matter(merged.drop_last(), sources, sources.drop_last(), l);
}

proof fn only_own_sources_matter<T>(merged: Seq<T>, first: Seq<int>, second: Seq<int>, l: int)
    requires
        merged.len() <= first.len(),
        merged.len() <= second.len(),
        forall|i: int| 0 <= i < merged.len() ==> first[i] == second[i],
    ensures
        items_from(merged, first, l) == items_from(merged, second, l),
    decreases merged.len(),
{
    if merged.len() > 0 {
        only_own_sources_matter(merged.drop_last(), first, second, l);
    }
}

proof fn a_batch_has_no_more_rows(batches: Seq<RecordBatch>, k: int)
    requires
        0 <= k < batches.len(),
    ensures
        batches[k].rows().len() <= all_rows(batches).len(),
    decreases batches.len(),
{
    let (earlier, last) = (batches.drop_last(), seq![batches.last()]);
    assert(batches =~= earlier + last);
    rows_of_two_lists(earlier, last);
    rows_of_one(batches.last());
    if k < batches.len() - 1 {
        a_batch_has_no_more_rows(earlier, k);
    }
}

proof fn other_batches_add_no_rows(merged: Seq<RecordBatch>, sources: Seq<int>, l: int)
    requires
        merged.len() <= sources.len(),
        forall|i: int|
            0 <= i < merged.len() && sources[i] != l ==> (#[trigger] merged[i]).rows().len() == 0,
    ensures
        all_rows(merged) == all_rows(items_from(merged, sources, l)),
    decreases merged.len(),
{
    if merged.len() > 0 {
        let (earlier, last) = (merged.drop_last(), seq![merged.last()]);
        let own = items_from(earlier, sources, l);
        assert forall|i: int| 0 <= i < earlier.len() && sources[i] != l implies (
        #[trigger] earlier[i]).rows().len() == 0 by {
            assert(merged[i] == earlier[i]);
        }
        other_batches_add_no_rows(earlier, sources, l);
        assert(merged =~= earlier + last);
        rows_of_two_lists(earlier, last);
        rows_of_one(merged.last());
        if sources[merged.len() - 1] == l {
            assert(own.push(merged.last()) =~= own + last);
            rows_of_two_lists(own, last);
        } else {
            assert(merged[merged.len() - 1].rows() =~= Seq::empty());
            assert(all_rows(merged) =~= all_rows(own));
        }
    }
}

/// The same if nothing may have been sent for the last batch yet.
proof fn first_rows_are_mapped(
    history: Seq<Taken<RecordBatch, RecordBatch>>,
    map: spec_fn(Row) -> Row,
    is_finished: bool,
)
    requires
        forall|i: int|
            0 <= i < history.len() ==> {
                let Taken { item, sent } = #[trigger] history[i];
                ||| all_rows(sent) == item.rows().map_values(map)
                ||| !is_finished && i == history.len() - 1 && sent.len() == 0
            },
    ensures
        ({
            let mapped = all_rows(items_taken(history)).map_values(map);
            &&& all_rows(items_sent(history)).is_prefix_of(mapped)
            &&& is_finished ==> all_rows(items_sent(history)) == mapped
        }),
{
    if history.len() == 0 || all_rows(history.last().sent) == history.last().item.rows().map_values(
        map,
    ) {
        assert(history.len() > 0 ==> history.last() == history[history.len() - 1]);
        rows_are_mapped_one_by_one(history, map);
    } else {
        let (earlier, last) = (history.drop_last(), history.last());
        assert(last == history[history.len() - 1]);
        assert forall|i: int| 0 <= i < earlier.len() implies all_rows((#[trigger] earlier[i]).sent)
            == earlier[i].item.rows().map_values(map) by {
            assert(earlier[i] == history[i]);
        }
        rows_are_mapped_one_by_one(earlier, map);
        taking_in_and_sending_goes_on(earlier, last.item, last.sent);
        assert(history =~= earlier.push(Taken { item: last.item, sent: last.sent }));
        assert(items_sent(history) =~= items_sent(earlier));
        assert(items_taken(history) =~= items_taken(earlier) + seq![last.item]);
        rows_of_two_lists(items_taken(earlier), seq![last.item]);
    }
}

/// If what was sent for each batch has its rows, changed by `map`, then so has all of it.
proof fn rows_are_mapped_one_by_one(
    history: Seq<Taken<RecordBatch, RecordBatch>>,
    map: spec_fn(Row) -> Row,
)
    requires
        forall|i: int|
            0 <= i < history.len() ==> all_rows((#[trigger] history[i]).sent)
                == history[i].item.rows().map_values(map),
    ensures
        all_rows(items_sent(history)) == all_rows(items_taken(history)).map_values(map),
    decreases history.len(),
{
    if history.len() == 0 {
        assert(items_sent(history) =~= Seq::empty());
        assert(items_taken(history) =~= Seq::empty());
        assert(all_rows(items_sent(history)) =~= all_rows(items_taken(history)).map_values(map));
    } else {
        let (earlier, last) = (history.drop_last(), history.last());
        rows_are_mapped_one_by_one(earlier, map);
        taking_in_and_sending_goes_on(earlier, last.item, last.sent);
        assert(history =~= earlier.push(Taken { item: last.item, sent: last.sent }));
        assert(history[history.len() - 1] == last);
        rows_of_two_lists(items_sent(earlier), last.sent);
        assert(items_taken(earlier).push(last.item) =~= items_taken(earlier) + seq![last.item]);
        rows_of_two_lists(items_taken(earlier), seq![last.item]);
        rows_of_one(last.item);
        assert(all_rows(items_sent(history)) =~= all_rows(items_taken(history)).map_values(map));
    }
}

} // verus!
