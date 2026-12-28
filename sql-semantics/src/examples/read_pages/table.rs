//! A scan of all rows of a table that decodes the pages itself.

use super::ReadPagesFactory;
#[cfg(verus_only)]
use super::ranges::types_of;
use super::row_groups::request_row_groups;
#[cfg(verus_only)]
use super::row_groups::{numbered_rows_are_the_rows, received_rows_are_table_rows, row_of};
#[cfg(verus_only)]
use super::{ReadPages, decodes_ranges_with, has_rows_of_types, read_pages_is_proved};
#[cfg(verus_only)]
use crate::examples::return_rows::pages_return;
#[cfg(verus_only)]
use crate::examples::scan_table::rows_with_columns;
#[cfg(verus_only)]
use crate::facts::arrivals::{
    a_list_is_part_of_all, each_item_is_in_a_list, rows_in, rows_of_batches_are_rows_of_items,
};
#[cfg(verus_only)]
use crate::facts::row_bags::{
    fewer_items_have_fewer_rows, fewer_rows_of_each, rows_of_both, rows_of_items, rows_of_lists,
    same_rows_of_each,
};
#[cfg(verus_only)]
use crate::facts::whole_columns::whole_columns_have_their_types;
#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, pick_columns};
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{
    Chain, definitions_of, have_types, operator_can_send, operators_can_send, sends_types,
    worker_count,
};
#[cfg(verus_only)]
use crate::pipeline::channels::{
    Channels, WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker,
};
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, Taken, all_rows, builds, items_sent, items_taken,
};
#[cfg(verus_only)]
use crate::scan::parquet_table::{Table, has_readable_columns, read_types};
#[cfg(verus_only)]
use crate::scan::predicate::conditions_of;
use crate::scan::request_injector::RequestInjector;
#[cfg(verus_only)]
use crate::scan::request_injector::{RequestPlan, are_handed_out};
#[cfg(verus_only)]
use crate::scan::scan_operators::{
    PageOfRequest, RowsToDecode, are_pages_of, cuts_requests, range_cutter_is_proved,
    requests_of_pages, rows_of_range, rows_of_ranges,
};
#[cfg(verus_only)]
use crate::scan::table_reads::{Request, RequestedRow, arrive_once, can_be_read, requests_of};
#[cfg(verus_only)]
use crate::sql::value::Rows;
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, return_to_worker_mpsc, stealable_fifo};
#[cfg(verus_only)]
use parquet_engine::{DecodeRange, DecompressedPage};
use parquet_engine::{ParquetTable, RangeCutterFactory, WorkerAllocator};
use planner::types::Type;
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What the range cutters do, by worker.
spec fn cutter_definitions(worker_count: nat) -> Seq<
    OperatorDefinition<DecompressedPage, DecodeRange>,
> {
    Seq::new(worker_count, |w: int| cuts_requests(seq![]))
}

/// What the operators that decode do, by worker.
spec fn decoder_definitions(worker_count: nat, types: Seq<Type>) -> Seq<
    OperatorDefinition<DecodeRange, RecordBatch>,
> {
    Seq::new(worker_count, |w: int| decodes_ranges_with(types))
}

spec fn range_rows() -> spec_fn(DecodeRange) -> Rows {
    |range: DecodeRange| range.requested_rows().to_multiset()
}

/// A range cutter sends the rows of the requests that its worker reads.
proof fn a_cutter_sends_requested_rows(
    sent: Seq<Seq<DecompressedPage>>,
    pages: Seq<Seq<DecompressedPage>>,
    ranges: Seq<Seq<DecodeRange>>,
    requests: Seq<Seq<Request>>,
    w: int,
    is_finished: bool,
)
    requires
        pages.len() == requests.len(),
        are_pages_of(sent.flatten_alt(), requests, is_finished),
        arrives_at_its_worker(sent, pages, is_finished),
        operators_can_send(cutter_definitions(pages.len()), pages, ranges, is_finished),
        0 <= w < pages.len(),
    ensures
        arrive_once(rows_of_ranges(ranges[w]).to_multiset(), requests[w], is_finished),
{
    let definition = cutter_definitions(pages.len())[w];
    assert(operator_can_send(definition, pages[w], ranges[w], is_finished));
    pages_return(sent, pages, requests, w, is_finished);
    let arrived = requests_of_pages(pages[w]);
    assert forall|request: Request| #[trigger] arrived.contains(request) implies requests[w].contains(
        request,
    ) by {
        let i = arrived.index_of(request);
        assert(pages[w][i].request() == request);
    }
}

/// A range that has rows is for one of the requests.
proof fn a_range_has_the_types(
    ranges: Seq<Seq<DecodeRange>>,
    requests: Seq<Seq<Request>>,
    types: Seq<Type>,
    range: DecodeRange,
)
    requires
        ranges.len() == requests.len(),
        forall|w: int|
            0 <= w < ranges.len() ==> arrive_once(
                rows_of_ranges(#[trigger] ranges[w]).to_multiset(),
                requests[w],
                false,
            ),
        forall|w: int, i: int|
            0 <= w < requests.len() && 0 <= i < requests[w].len() ==> requested_types(
                #[trigger] requests[w][i],
            ) == types,
        ranges.flatten_alt().contains(range),
    ensures
        has_rows_of_types(range, types),
{
    if range.requested_rows().len() > 0 {
        each_item_is_in_a_list(ranges, ranges.flatten_alt().index_of(range));
        let (w, i) = choose|w: int, i: int|
            0 <= w < ranges.len() && 0 <= i < ranges[w].len() && #[trigger] ranges[w][i] == range;
        let lists = ranges[w].map_values(|range: DecodeRange| rows_of_range(range));
        assert(lists[i] == rows_of_range(range));
        a_list_is_part_of_all(lists, i, 0);
        let row = rows_of_range(range)[0];
        assert(rows_of_ranges(ranges[w]).to_multiset().count(row) > 0);
        assert(requests[w].contains(row.request));
        assert(requested_types(requests[w][requests[w].index_of(row.request)]) == types);
    }
}

spec fn requested_types(request: Request) -> Seq<Type> {
    read_types(request.columns, request.table.column_types())
}

/// An operator that decodes sends the rows of the ranges that it took in.
proof fn a_decoder_sends_the_rows(
    history: Seq<Taken<DecodeRange, RecordBatch>>,
    types: Seq<Type>,
    is_finished: bool,
)
    requires
        (decodes_ranges_with(types).allows)(history, is_finished),
    ensures
        ({
            let sent = rows_of_items(items_sent(history), rows_in());
            let taken = rows_of_items(items_taken(history), range_rows());
            &&& sent.subset_of(taken)
            &&& is_finished ==> sent == taken
        }),
        forall|i: int|
            0 <= i < items_sent(history).len() ==> (
            #[trigger] items_sent(history)[i]).column_types() == types,
    decreases history.len(),
{
    if history.len() > 0 {
        let last = history.len() - 1;
        let earlier = history.drop_last();
        let taken = history[last];
        assert((decodes_ranges_with(types).allows)(earlier, true)) by {
            assert forall|i: int| 0 <= i < earlier.len() implies {
                &&& all_rows((#[trigger] earlier[i]).sent) == earlier[i].item.requested_rows()
                &&& forall|j: int|
                    0 <= j < earlier[i].sent.len() ==> (
                    #[trigger] earlier[i].sent[j]).column_types() == types
            } by {
                assert(earlier[i] == history[i]);
            }
        }
        a_decoder_sends_the_rows(earlier, types, true);
        rows_of_batches_are_rows_of_items(taken.sent);
        let rows = all_rows(taken.sent);
        let all = taken.item.requested_rows();
        assert(rows.to_multiset().subset_of(all.to_multiset())) by {
            if rows != all {
                assert(all =~= rows + all.skip(rows.len() as int));
                vstd::seq_lib::lemma_multiset_commutative(rows, all.skip(rows.len() as int));
            }
        }
        let sent_of = |taken: Taken<DecodeRange, RecordBatch>| taken.sent;
        assert(history.map_values(sent_of).drop_last() =~= earlier.map_values(sent_of));
        assert(items_sent(history) == items_sent(earlier) + taken.sent);
        rows_of_both(items_sent(earlier), taken.sent, rows_in());
        assert(items_taken(history).drop_last() =~= items_taken(earlier));
    }
}

/// What all of them send has `types`, and the rows of all ranges.
proof fn decoders_send_the_rows(
    ranges: Seq<Seq<DecodeRange>>,
    batches: Seq<Seq<RecordBatch>>,
    types: Seq<Type>,
    is_finished: bool,
)
    requires
        operators_can_send(decoder_definitions(ranges.len(), types), ranges, batches, is_finished),
    ensures
        have_types(batches, types),
        ({
            let sent = rows_of_items(batches.flatten_alt(), rows_in());
            let taken = rows_of_items(ranges.flatten_alt(), range_rows());
            &&& sent.subset_of(taken)
            &&& is_finished ==> sent == taken
        }),
{
    let rows_of_batches = |items: Seq<RecordBatch>| rows_of_items(items, rows_in());
    let rows_of_taken = |items: Seq<DecodeRange>| rows_of_items(items, range_rows());
    assert forall|w: int| 0 <= w < batches.len() implies {
        &&& rows_of_batches(#[trigger] batches[w]).subset_of(rows_of_taken(ranges[w]))
        &&& is_finished ==> rows_of_batches(batches[w]) == rows_of_taken(ranges[w])
        &&& forall|i: int|
            0 <= i < batches[w].len() ==> (#[trigger] batches[w][i]).column_types() == types
    } by {
        let definition = decoder_definitions(ranges.len(), types)[w];
        assert(operator_can_send(definition, ranges[w], batches[w], is_finished));
        let history = choose|history: Seq<Taken<DecodeRange, RecordBatch>>|
            {
                &&& #[trigger] (definition.allows)(history, is_finished)
                &&& items_taken(history) == ranges[w]
                &&& items_sent(history) == batches[w]
            };
        a_decoder_sends_the_rows(history, types, is_finished);
    }
    rows_of_lists(batches, rows_in());
    rows_of_lists(ranges, range_rows());
    fewer_rows_of_each(batches, rows_of_batches, ranges, rows_of_taken);
    if is_finished {
        same_rows_of_each(batches, rows_of_batches, ranges, rows_of_taken);
    }
}

/// Without their numbers, the rows of the ranges are what the ranges have.
proof fn numbers_do_not_matter(ranges: Seq<Seq<DecodeRange>>)
    ensures
        rows_of_items(
            ranges.map_values(|ranges: Seq<DecodeRange>| rows_of_ranges(ranges)).flatten_alt(),
            row_of(),
        ) == rows_of_items(ranges.flatten_alt(), range_rows()),
{
    let numbered = ranges.map_values(|ranges: Seq<DecodeRange>| rows_of_ranges(ranges));
    let rows_of_numbered = |rows: Seq<RequestedRow>|
        rows_of_items(rows, row_of());
    assert forall|w: int| 0 <= w < ranges.len() implies rows_of_numbered(#[trigger] numbered[w])
        == rows_of_items(ranges[w], range_rows()) by {
        let lists = ranges[w].map_values(|range: DecodeRange| rows_of_range(range));
        assert forall|i: int| 0 <= i < lists.len() implies rows_of_numbered(#[trigger] lists[i])
            == range_rows()(ranges[w][i]) by {
            let range = ranges[w][i];
            numbered_rows_are_the_rows(range.request(), range.first_row(), range.requested_rows());
        }
        rows_of_lists(lists, row_of());
        same_rows_of_each(lists, rows_of_numbered, ranges[w], range_rows());
    }
    rows_of_lists(numbered, row_of());
    rows_of_lists(ranges, range_rows());
    same_rows_of_each(
        numbered,
        rows_of_numbered,
        ranges,
        |items: Seq<DecodeRange>| rows_of_items(items, range_rows()),
    );
}

/// Nothing is requested while the query runs.
spec fn plan_requests(table: &ParquetTable, initial_requests: Seq<Request>) -> RequestPlan {
    RequestPlan { table: *table, initial_requests, can_follow: |request: Request| false }
}

/// Reads `columns` of all rows of `table`, like pivot's scan does.
pub fn read_table(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    column_types: Vec<Type>,
) -> (rows: BoxedChain<RecordBatch>)
    requires
        columns.len() > 0,
        has_readable_columns(table.column_types(), columns@),
        column_types@ == pick_columns(table.column_types(), columns@),
    ensures
        rows.worker_count() == worker_count(*dispatcher),
        sends_types(rows, column_types@),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            rows.can_send(sent, is_finished) ==> {
                let all = rows_of_items(sent.flatten_alt(), rows_in());
                &&& sent.len() == rows.worker_count()
                &&& all.subset_of(rows_with_columns(table.rows_by_row_group(), columns@))
                &&& is_finished ==> all == rows_with_columns(table.rows_by_row_group(), columns@)
            },
{
    let ghost read = columns@;
    let ghost types = column_types@;
    let initial_requests = request_row_groups(table, columns);
    let ghost plan = plan_requests(&**table, requests_of(initial_requests@));
    let (injector, senders) = RequestInjector::create(
        dispatcher,
        table,
        initial_requests,
        Ghost(plan.can_follow),
    );
    let ghost requests = injector.requests();
    for mut sender in senders {
        sender.close();
    }
    proof {
        whole_columns_have_their_types(read, table.column_types());
        assert forall|w: int, i: int|
            0 <= w < requests.len() && 0 <= i < requests[w].len() implies {
            &&& can_be_read(#[trigger] requests[w][i])
            &&& requested_types(requests[w][i]) == types
        } by {
            assert(plan.initial_requests.contains(requests[w][i]));
        }
    }
    let pages = injector.read_pages(dispatcher);
    let worker_count = pages.dispatcher().worker_count();
    let no_conditions = Arc::new(Vec::new());
    let ghost cutter_work = cutter_definitions(worker_count as nat);
    let ghost decoder_work = decoder_definitions(worker_count as nat, types);
    let mut cutters: Vec<RangeCutterFactory> = Vec::new();
    let mut decoders: Vec<ReadPagesFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            cutters.len() == decoders.len() == worker,
            cutter_work == cutter_definitions(worker_count as nat),
            decoder_work == decoder_definitions(worker_count as nat, types),
            no_conditions@.len() == 0,
            column_types@ == types,
            forall|w: int|
                0 <= w < cutters.len() ==> builds(#[trigger] cutters[w], cutter_work[w]),
            forall|w: int|
                0 <= w < decoders.len() ==> builds(#[trigger] decoders[w], decoder_work[w]),
    {
        proof {
            assert(conditions_of(no_conditions@) =~= seq![]);
        }
        cutters.push(
            RangeCutterFactory {
                eq_predicates: no_conditions.clone(),
                outstanding_row_groups: None,
                allocator: Arc::new(WorkerAllocator::new()),
                keep_dictionary_pages: true,
            },
        );
        let column_types = column_types.clone();
        proof {
            assert(column_types@ =~= types);
        }
        decoders.push(ReadPagesFactory { column_types });
    }
    let page_channels = return_to_worker_mpsc(worker_count);
    proof {
        range_cutter_is_proved();
        read_pages_is_proved();
        assert(definitions_of(cutters@) =~= cutter_work);
        assert(definitions_of(decoders@) =~= decoder_work);
        assert forall|sent: Seq<Seq<DecompressedPage>>, w: int, i: int|
            pages.can_send(sent, false) && 0 <= w < sent.len() && 0 <= i
                < sent[w].len() implies page_channels.can_carry(#[trigger] sent[w][i]) by {
            let all = sent.flatten_alt();
            a_list_is_part_of_all(sent, w, i);
            let k = all.index_of(sent[w][i]);
            assert(0 <= all[k].worker() < worker_count);
        }
        assert forall|
            sent: Seq<Seq<DecompressedPage>>,
            read: Seq<Seq<DecompressedPage>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && pages.can_send(sent, false)
                && #[trigger] page_channels.can_deliver(sent, read, false) && 0 <= w < read.len()
                && 0 <= i < read[w].len() implies (cutter_work[w].accepts)(
            read[w].take(i),
            #[trigger] read[w][i],
        ) by {
            assert(arrives_at_its_worker(sent, read, false));
            pages_return(sent, read, requests, w, false);
            let page = read[w][i];
            assert(requests[w].contains(page.request()));
            let k = requests[w].index_of(page.request());
            assert(can_be_read(requests[w][k]));
        }
    }
    let ranges = pages.chain(page_channels, cutters).boxed();
    proof {
        assert forall|cut: Seq<Seq<DecodeRange>>, is_finished: bool| #[trigger]
            ranges.can_send(cut, is_finished) implies {
            &&& cut.len() == worker_count
            &&& forall|w: int|
                0 <= w < cut.len() ==> arrive_once(
                    rows_of_ranges(#[trigger] cut[w]).to_multiset(),
                    requests[w],
                    is_finished,
                )
        } by {
            let (sent, read) = choose|
                sent: Seq<Seq<DecompressedPage>>,
                read: Seq<Seq<DecompressedPage>>,
            |
                {
                    &&& sent.len() == worker_count
                    &&& #[trigger] pages.can_send(sent, is_finished)
                    &&& #[trigger] page_channels.can_deliver(sent, read, is_finished)
                    &&& operators_can_send(cutter_work, read, cut, is_finished)
                };
            assert(arrives_at_its_worker(sent, read, is_finished));
            assert forall|w: int| 0 <= w < cut.len() implies arrive_once(
                rows_of_ranges(#[trigger] cut[w]).to_multiset(),
                requests[w],
                is_finished,
            ) by {
                a_cutter_sends_requested_rows(sent, read, cut, requests, w, is_finished);
            }
        }
    }
    let range_channels = stealable_fifo(ranges.dispatcher().topology());
    proof {
        assert forall|
            cut: Seq<Seq<DecodeRange>>,
            taken: Seq<Seq<DecodeRange>>,
            w: int,
            i: int,
        |
            cut.len() == worker_count && ranges.can_send(cut, false)
                && #[trigger] range_channels.can_deliver(cut, taken, false) && 0 <= w < taken.len()
                && 0 <= i < taken[w].len() implies (decoder_work[w].accepts)(
            taken[w].take(i),
            #[trigger] taken[w][i],
        ) by {
            assert(arrives_at_any_worker(cut, taken, false));
            let range = taken[w][i];
            a_list_is_part_of_all(taken, w, i);
            assert(taken.flatten_alt().to_multiset().contains(range));
            assert(cut.flatten_alt().to_multiset().contains(range));
            a_range_has_the_types(cut, requests, types, range);
        }
    }
    let rows = ranges.chain(range_channels, decoders).boxed();
    proof {
        assert forall|batches: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            rows.can_send(batches, is_finished) implies {
            let arrived = rows_of_items(batches.flatten_alt(), rows_in());
            let expected = rows_with_columns(table.rows_by_row_group(), read);
            &&& batches.len() == rows.worker_count()
            &&& have_types(batches, types)
            &&& arrived.subset_of(expected)
            &&& is_finished ==> arrived == expected
        } by {
            let (cut, taken) = choose|cut: Seq<Seq<DecodeRange>>, taken: Seq<Seq<DecodeRange>>|
                {
                    &&& cut.len() == worker_count
                    &&& #[trigger] ranges.can_send(cut, is_finished)
                    &&& #[trigger] range_channels.can_deliver(cut, taken, is_finished)
                    &&& operators_can_send(decoder_work, taken, batches, is_finished)
                };
            assert(arrives_at_any_worker(cut, taken, is_finished));
            decoders_send_the_rows(taken, batches, types, is_finished);
            fewer_items_have_fewer_rows(taken.flatten_alt(), cut.flatten_alt(), range_rows());
            if is_finished {
                fewer_items_have_fewer_rows(cut.flatten_alt(), taken.flatten_alt(), range_rows());
                assert(rows_of_items(cut.flatten_alt(), range_rows()) =~= rows_of_items(
                    taken.flatten_alt(),
                    range_rows(),
                ));
            }
            numbers_do_not_matter(cut);
            let received = cut.map_values(|ranges: Seq<DecodeRange>| rows_of_ranges(ranges));
            received_rows_are_table_rows(**table, read, plan, requests, received, is_finished);
        }
    }
    rows
}

} // verus!
