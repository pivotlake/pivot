//! A scan whose workers ask for row groups while the query runs, so that a row group nobody asks
//! for is not read at all.
//!
//! `read_requested_ranges` is the chain: the ranges of rows of the row groups that were asked
//! for, each with the worker that read it, and what each worker sends its requests into. Nothing
//! is read from the start.
//!
//! Two workers could ask for the same row group, and its rows would then come twice. So each
//! row group belongs to one worker (`is_read_for_share`), and the operator that takes the ranges
//! has to see that each was read by the worker that its row group belongs to.
//! `taken_rows_are_wanted_table_rows` then says which rows all ranges stand for: rows of the
//! table, each once, and every wanted row if each worker asked for the row groups it owns that
//! hold one.

use sql_semantics::examples::carry_info::{
    AddInfoFactory, WithInfo, add_info_is_proved, all_have_info, take_info_off, without_info,
};
use sql_semantics::examples::read_pages::row_groups::{
    numbered_rows_are_the_rows, request_row_group, request_row_groups, row_of,
};
use sql_semantics::examples::return_rows::{Reader, cutter_definitions, pages_return};
use sql_semantics::examples::scan_table::{pick_from_each, rows_with_columns};
use sql_semantics::facts::arrivals::{a_list_is_part_of_all, each_item_is_in_a_list};
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, filtering_a_list_filters_its_bag,
    filtering_each_item_filters_all, item_is_only_in_its_list, items_without_rows_do_not_matter,
    rows_of_items, rows_of_lists, same_rows_of_each,
};
use sql_semantics::facts::whole_columns::whole_columns_are_picked;
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, definitions_of, operator_can_send, operators_can_send, worker_count,
};
use sql_semantics::pipeline::channels::{
    Channels, WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker,
};
use sql_semantics::pipeline::operator::{
    OperatorDefinition, Taken, UnaryFactorySpec, builds, is_proved, items_sent, items_taken,
};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns, rows_have_their_types};
use sql_semantics::scan::predicate::conditions_of;
use sql_semantics::scan::request_injector::{
    RequestInjector, RequestPlan, RequestSender, are_handed_out,
};
use sql_semantics::scan::scan_operators::{
    PageOfRequest, RowsToDecode, are_pages_of, cuts_requests, range_cutter_is_proved,
    requests_of_pages, rows_of_range, rows_of_ranges,
};
use sql_semantics::scan::table_reads::{
    ReadRequest, Request, RequestedRow, arrive_once, can_be_read, is_from_table, number_rows,
    requests_of,
};
use sql_semantics::sql::operator::read_columns;
use sql_semantics::sql::value::{Row, Rows};
use dispatch::{DataFlowDispatcher, UnaryFactory, return_to_worker_mpsc};
use parquet_engine::{
    DecodeRange, DecompressedPage, ParquetTable, RangeCutter, RangeCutterFactory, WorkerAllocator,
};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// A range of rows, and the worker that read it.
pub type ReadRange = WithInfo<Reader, DecodeRange>;

/// Whether a request asks for `columns` of all rows of a row group of `table`.
pub open spec fn is_row_group_request(
    table: ParquetTable,
    columns: Seq<usize>,
) -> spec_fn(Request) -> bool {
    |request: Request|
        exists|row_group: int|
            0 <= row_group < table.rows_by_row_group().len() && request
                == #[trigger] request_row_group(table, row_group, columns)
}

/// What the workers can ask for: nothing is asked for from the start, and then any row group.
pub open spec fn plan_late_requests(table: ParquetTable, columns: Seq<usize>) -> RequestPlan {
    RequestPlan {
        table,
        initial_requests: Seq::empty(),
        can_follow: is_row_group_request(table, columns),
    }
}

/// The same, with requests from the start.
spec fn plan_requests(
    table: &ParquetTable,
    initial_requests: Seq<Request>,
    columns: Seq<usize>,
) -> RequestPlan {
    RequestPlan { table: *table, initial_requests, can_follow: is_row_group_request(*table, columns) }
}

/// Whether everything that the workers read is `columns` of a whole row group of `table`.
pub open spec fn are_requests_of_row_groups(
    requests: Seq<Seq<Request>>,
    table: ParquetTable,
    columns: Seq<usize>,
) -> bool {
    forall|w: int, i: int|
        0 <= w < requests.len() && 0 <= i < requests[w].len() ==> is_row_group_request(
            table,
            columns,
        )(#[trigger] requests[w][i])
}

/// Whether `cut[w]` can be the ranges that worker `w` cut: each names that worker, and their
/// rows are those of what the worker read, each once, and all of them when `is_finished`.
pub open spec fn are_cut_for(
    cut: Seq<Seq<ReadRange>>,
    requests: Seq<Seq<Request>>,
    is_finished: bool,
) -> bool {
    &&& cut.len() == requests.len()
    &&& forall|w: int|
        0 <= w < cut.len() ==> {
            &&& all_have_info(#[trigger] cut[w], Reader { worker: w as usize })
            &&& arrive_once(
                rows_of_ranges(without_info(cut[w])).to_multiset(),
                requests[w],
                is_finished,
            )
        }
}

/// Whether a range was read by the worker that its row group belongs to, of `worker_count`
/// workers: row group `g` belongs to worker `g % worker_count`.
pub open spec fn is_read_for_share(range: ReadRange, worker_count: int) -> bool {
    &&& worker_count > 0
    &&& range.item.request().row_group % worker_count == range.info.worker
}

/// The rows that a range stands for.
pub open spec fn rows_of_read_range() -> spec_fn(ReadRange) -> Rows {
    |range: ReadRange| range.item.requested_rows().to_multiset()
}

/// The rows that a range stands for, each with its place in the request.
spec fn numbered_rows_of() -> spec_fn(ReadRange) -> Multiset<RequestedRow> {
    |range: ReadRange| rows_of_range(range.item).to_multiset()
}

/// The same, but only of a range that `reader` read.
spec fn rows_read_by(reader: int) -> spec_fn(ReadRange) -> Multiset<RequestedRow> {
    |range: ReadRange|
        if range.info.worker == reader {
            rows_of_range(range.item).to_multiset()
        } else {
            Multiset::empty()
        }
}

/// The rows of all `ranges`, each with its place in the request.
spec fn number_rows_of_ranges(ranges: Seq<ReadRange>) -> Seq<RequestedRow> {
    ranges.map_values(|range: ReadRange| rows_of_range(range.item)).flatten_alt()
}

/// The items of a list, in any order.
spec fn items_of<V>() -> spec_fn(Seq<V>) -> Multiset<V> {
    |items: Seq<V>| items.to_multiset()
}

/// The rows of a row group as what comes back for a request of all of them.
spec fn number_row_group(table: ParquetTable, row_group: int, columns: Seq<usize>) -> Seq<
    RequestedRow,
> {
    number_rows(
        request_row_group(table, row_group, columns),
        0,
        pick_from_each(table.rows_by_row_group()[row_group], columns),
    )
}

/// The rows of each row group, numbered.
spec fn number_row_groups(table: ParquetTable, columns: Seq<usize>) -> Seq<Seq<RequestedRow>> {
    Seq::new(
        table.rows_by_row_group().len(),
        |row_group: int| number_row_group(table, row_group, columns),
    )
}

/// Items of which none has a row have no rows together.
proof fn items_without_rows_have_none<T, V>(items: Seq<T>, rows_of: spec_fn(T) -> Multiset<V>)
    requires
        forall|i: int| 0 <= i < items.len() ==> rows_of(#[trigger] items[i]) == Multiset::<V>::empty(),
    ensures
        rows_of_items(items, rows_of) == Multiset::<V>::empty(),
    decreases items.len(),
{
    if items.len() > 0 {
        items_without_rows_have_none(items.drop_last(), rows_of);
        assert(rows_of(items[items.len() - 1]) == Multiset::<V>::empty());
        assert(rows_of_items(items, rows_of) =~= Multiset::<V>::empty());
    }
}

/// If only one item has rows, those are the rows of all.
proof fn only_one_item_has_rows<T, V>(items: Seq<T>, rows_of: spec_fn(T) -> Multiset<V>, l: int)
    requires
        0 <= l < items.len(),
        forall|i: int|
            0 <= i < items.len() && i != l ==> rows_of(#[trigger] items[i]) == Multiset::<V>::empty(),
    ensures
        rows_of_items(items, rows_of) == rows_of(items[l]),
    decreases items.len(),
{
    let earlier = items.drop_last();
    if l == items.len() - 1 {
        items_without_rows_have_none(earlier, rows_of);
    } else {
        only_one_item_has_rows(earlier, rows_of, l);
        assert(rows_of(items[items.len() - 1]) == Multiset::<V>::empty());
    }
    assert(rows_of_items(items, rows_of) =~= rows_of(items[l]));
}

/// The items of lists put together are the items of each list.
proof fn a_flat_list_has_the_items_of_each<V>(lists: Seq<Seq<V>>)
    ensures
        lists.flatten_alt().to_multiset() == rows_of_items(lists, items_of()),
    decreases lists.len(),
{
    if lists.len() > 0 {
        let earlier = lists.drop_last();
        a_flat_list_has_the_items_of_each(earlier);
        vstd::seq_lib::lemma_multiset_commutative(earlier.flatten_alt(), lists.last());
        assert(lists.flatten_alt() == earlier.flatten_alt() + lists.last());
        assert(lists.flatten_alt().to_multiset() =~= rows_of_items(lists, items_of()));
    } else {
        assert(lists.flatten_alt() =~= Seq::<V>::empty());
        assert(lists.flatten_alt().to_multiset() =~= rows_of_items(lists, items_of()));
    }
}

/// If each item has `value` as often with `first` as with `second`, so have all together.
proof fn same_count_of_each<T, V>(
    items: Seq<T>,
    first: spec_fn(T) -> Multiset<V>,
    second: spec_fn(T) -> Multiset<V>,
    value: V,
)
    requires
        forall|i: int|
            0 <= i < items.len() ==> first(#[trigger] items[i]).count(value) == second(
                items[i],
            ).count(value),
    ensures
        rows_of_items(items, first).count(value) == rows_of_items(items, second).count(value),
    decreases items.len(),
{
    if items.len() > 0 {
        same_count_of_each(items.drop_last(), first, second, value);
        assert(first(items[items.len() - 1]).count(value) == second(
            items[items.len() - 1],
        ).count(value));
    }
}

/// Without the info on what was sent, a history sent the same items without it.
proof fn info_comes_off_what_was_sent<I, T>(history: Seq<Taken<I, WithInfo<Reader, T>>>)
    ensures
        items_sent(take_info_off(history)) == without_info(items_sent(history)),
    decreases history.len(),
{
    let hidden = take_info_off(history);
    let sent = |taken: Taken<I, WithInfo<Reader, T>>| taken.sent;
    let hidden_sent = |taken: Taken<I, T>| taken.sent;
    if history.len() > 0 {
        let earlier = history.drop_last();
        info_comes_off_what_was_sent(earlier);
        assert(hidden.drop_last() =~= take_info_off(earlier));
        assert(hidden.map_values(hidden_sent).drop_last() =~= hidden.drop_last().map_values(
            hidden_sent,
        ));
        assert(history.map_values(sent).drop_last() =~= earlier.map_values(sent));
        assert(items_sent(hidden) =~= without_info(items_sent(history)));
    } else {
        assert(items_sent(hidden) =~= without_info(items_sent(history)));
    }
}

/// The range cutter of a worker puts the worker on each range, and sends the rows of what the
/// worker read.
proof fn a_cutter_sends_rows_of_its_worker(
    sent: Seq<Seq<DecompressedPage>>,
    pages: Seq<Seq<DecompressedPage>>,
    cut: Seq<Seq<ReadRange>>,
    requests: Seq<Seq<Request>>,
    w: int,
    is_finished: bool,
)
    requires
        pages.len() == requests.len(),
        are_pages_of(sent.flatten_alt(), requests, is_finished),
        arrives_at_its_worker(sent, pages, is_finished),
        operators_can_send(cutter_definitions(pages.len(), seq![]), pages, cut, is_finished),
        0 <= w < pages.len(),
    ensures
        all_have_info(cut[w], Reader { worker: w as usize }),
        arrive_once(rows_of_ranges(without_info(cut[w])).to_multiset(), requests[w], is_finished),
{
    let reader = Reader { worker: w as usize };
    let definition = cutter_definitions(pages.len(), seq![])[w];
    assert(operator_can_send(definition, pages[w], cut[w], is_finished));
    let history = choose|history: Seq<Taken<DecompressedPage, ReadRange>>|
        {
            &&& #[trigger] (definition.allows)(history, is_finished)
            &&& items_taken(history) == pages[w]
            &&& items_sent(history) == cut[w]
        };
    let lists = history.map_values(|taken: Taken<DecompressedPage, ReadRange>| taken.sent);
    assert forall|i: int| 0 <= i < cut[w].len() implies (#[trigger] cut[w][i]).info == reader by {
        each_item_is_in_a_list(lists, i);
        let (t, j) = choose|t: int, j: int|
            0 <= t < lists.len() && 0 <= j < lists[t].len() && #[trigger] lists[t][j]
                == lists.flatten_alt()[i];
        assert(all_have_info(history[t].sent, reader));
        assert(history[t].sent[j].info == reader);
    }
    let plain = take_info_off(history);
    info_comes_off_what_was_sent(history);
    assert(items_taken(plain) =~= pages[w]);
    assert((cuts_requests(seq![]).allows)(plain, is_finished));
    pages_return(sent, pages, requests, w, is_finished);
    let arrived = requests_of_pages(pages[w]);
    assert forall|request: Request| #[trigger] arrived.contains(request) implies requests[w].contains(
        request,
    ) by {
        let i = arrived.index_of(request);
        assert(pages[w][i].request() == request);
    }
}

/// A range that was cut and has rows is for a row group of the table.
pub proof fn a_cut_range_is_of_a_row_group(
    cut: Seq<Seq<ReadRange>>,
    requests: Seq<Seq<Request>>,
    table: ParquetTable,
    columns: Seq<usize>,
    w: int,
    i: int,
    is_finished: bool,
)
    requires
        are_cut_for(cut, requests, is_finished),
        are_requests_of_row_groups(requests, table, columns),
        0 <= w < cut.len(),
        0 <= i < cut[w].len(),
        cut[w][i].item.requested_rows().len() > 0,
    ensures
        is_row_group_request(table, columns)(cut[w][i].item.request()),
{
    let range = cut[w][i].item;
    let plain = without_info(cut[w]);
    let lists = plain.map_values(|range: DecodeRange| rows_of_range(range));
    assert(lists[i] == rows_of_range(range));
    a_list_is_part_of_all(lists, i, 0);
    let row = rows_of_range(range)[0];
    assert(rows_of_ranges(plain).to_multiset().count(row) > 0);
    assert(requests[w].contains(row.request));
    let k = requests[w].index_of(row.request);
    assert(is_row_group_request(table, columns)(requests[w][k]));
}

/// The ranges of `columns` of the row groups of `table` that the workers ask for, each with the
/// worker that read it and the pages that its rows are in, and what each worker sends its
/// requests into. A worker asks for whole row groups, each at most once, and then closes what
/// it sends them into; the scan does not end before every worker has.
pub fn read_requested_ranges(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
) -> (read: (BoxedChain<ReadRange>, Vec<RequestSender>, Ghost<Seq<Seq<Request>>>))
    requires
        columns.len() > 0,
        has_readable_columns(table.column_types(), columns@),
    ensures
        ({
            let (ranges, senders, requests) = read;
            &&& ranges.worker_count() == worker_count(*dispatcher)
            &&& requests@.len() == worker_count(*dispatcher)
            &&& are_requests_of_row_groups(requests@, **table, columns@)
            &&& requests@.len() == 0 ==> forall|row_group: int|
                0 <= row_group < table.rows_by_row_group().len()
                    ==> (#[trigger] table.rows_by_row_group()[row_group]).len() == 0
            &&& senders.len() == worker_count(*dispatcher)
            &&& forall|w: int|
                0 <= w < senders.len() ==> {
                    let sender = #[trigger] senders[w];
                    &&& sender.plan() == plan_late_requests(**table, columns@)
                    &&& sender.requests() == requests@[w]
                    &&& sender.sent() == Seq::<Request>::empty()
                    &&& !sender.closed()
                }
            &&& forall|cut: Seq<Seq<ReadRange>>, is_finished: bool| #[trigger]
                ranges.can_send(cut, is_finished) ==> are_cut_for(cut, requests@, is_finished)
        }),
{
    let ghost read = columns@;
    let ghost row_groups = table.rows_by_row_group();
    let worker_count = dispatcher.worker_count();
    // With no worker nobody would ask for a row group, so all are asked for from the start.
    let initial_requests = if worker_count == 0 {
        request_row_groups(table, columns)
    } else {
        Vec::new()
    };
    let ghost initial = requests_of(initial_requests@);
    let ghost plan = plan_requests(&**table, initial, read);
    proof {
        if worker_count > 0 {
            assert(initial =~= Seq::<Request>::empty());
        }
    }
    let (injector, senders) = RequestInjector::create(
        dispatcher,
        table,
        initial_requests,
        Ghost(plan.can_follow),
    );
    let ghost requests = injector.requests();
    proof {
        assert forall|w: int, i: int|
            0 <= w < requests.len() && 0 <= i < requests[w].len() implies {
            &&& can_be_read(#[trigger] requests[w][i])
            &&& is_row_group_request(**table, read)(requests[w][i])
        } by {
            let request = requests[w][i];
            if initial.contains(request) {
                let k = initial.index_of(request);
                assert(initial[k] == request_row_group(**table, initial[k].row_group, read));
            }
        }
        if worker_count == 0 {
            assert forall|row_group: int| 0 <= row_group < row_groups.len() implies (
            #[trigger] row_groups[row_group]).len() == 0 by {
                if row_groups[row_group].len() > 0 {
                    assert(initial.contains(request_row_group(**table, row_group, read)));
                }
            }
        }
    }
    let pages = injector.read_pages(dispatcher);
    let no_conditions = Arc::new(Vec::new());
    let ghost cutter_work = cutter_definitions(worker_count as nat, seq![]);
    let mut cutters: Vec<AddInfoFactory<Reader, RangeCutterFactory>> = Vec::new();
    for worker in 0..worker_count
        invariant
            cutters.len() == worker,
            cutter_work == cutter_definitions(worker_count as nat, seq![]),
            no_conditions@.len() == 0,
            forall|w: int|
                0 <= w < cutters.len() ==> builds(#[trigger] cutters[w], cutter_work[w]),
    {
        proof {
            assert(conditions_of(no_conditions@) =~= seq![]);
        }
        let cutter = RangeCutterFactory {
            eq_predicates: no_conditions.clone(),
            outstanding_row_groups: None,
            allocator: Arc::new(WorkerAllocator::new()),
            keep_dictionary_pages: true,
        };
        cutters.push(AddInfoFactory { factory: cutter, info: Reader { worker } });
    }
    let page_channels = return_to_worker_mpsc(worker_count);
    proof {
        range_cutter_is_proved();
        add_info_is_proved::<Reader, DecompressedPage, DecodeRange, RangeCutter>();
        assert(definitions_of(cutters@) =~= cutter_work);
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
            read_pages: Seq<Seq<DecompressedPage>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && pages.can_send(sent, false)
                && #[trigger] page_channels.can_deliver(sent, read_pages, false) && 0 <= w
                < read_pages.len() && 0 <= i < read_pages[w].len() implies (cutter_work[w].accepts)(
            read_pages[w].take(i),
            #[trigger] read_pages[w][i],
        ) by {
            assert(arrives_at_its_worker(sent, read_pages, false));
            pages_return(sent, read_pages, requests, w, false);
            let page = read_pages[w][i];
            assert(requests[w].contains(page.request()));
            let k = requests[w].index_of(page.request());
            assert(can_be_read(requests[w][k]));
        }
    }
    let ranges = pages.chain(page_channels, cutters).boxed();
    proof {
        assert forall|cut: Seq<Seq<ReadRange>>, is_finished: bool| #[trigger]
            ranges.can_send(cut, is_finished) implies are_cut_for(cut, requests, is_finished) by {
            let (sent, read_pages) = choose|
                sent: Seq<Seq<DecompressedPage>>,
                read_pages: Seq<Seq<DecompressedPage>>,
            |
                {
                    &&& sent.len() == worker_count
                    &&& #[trigger] pages.can_send(sent, is_finished)
                    &&& #[trigger] page_channels.can_deliver(sent, read_pages, is_finished)
                    &&& operators_can_send(cutter_work, read_pages, cut, is_finished)
                };
            assert(arrives_at_its_worker(sent, read_pages, is_finished));
            assert forall|w: int| 0 <= w < cut.len() implies {
                &&& all_have_info(#[trigger] cut[w], Reader { worker: w as usize })
                &&& arrive_once(
                    rows_of_ranges(without_info(cut[w])).to_multiset(),
                    requests[w],
                    is_finished,
                )
            } by {
                a_cutter_sends_rows_of_its_worker(sent, read_pages, cut, requests, w, is_finished);
            }
        }
    }
    (ranges, senders, Ghost(requests))
}

/// What the cutters sent with the rows of one reader only are the rows of that reader's ranges.
proof fn rows_cut_by_a_reader(cut: Seq<Seq<ReadRange>>, reader: int)
    requires
        cut.len() <= usize::MAX,
        forall|w: int|
            0 <= w < cut.len() ==> all_have_info(#[trigger] cut[w], Reader { worker: w as usize }),
        0 <= reader < cut.len(),
    ensures
        rows_of_items(cut.flatten_alt(), rows_read_by(reader)) == rows_of_ranges(
            without_info(cut[reader]),
        ).to_multiset(),
{
    let of_reader = rows_read_by(reader);
    let of_list = |items: Seq<ReadRange>| rows_of_items(items, of_reader);
    rows_of_lists(cut, of_reader);
    assert forall|w: int| 0 <= w < cut.len() && w != reader implies of_list(#[trigger] cut[w])
        == Multiset::<RequestedRow>::empty() by {
        assert forall|i: int| 0 <= i < cut[w].len() implies of_reader(#[trigger] cut[w][i])
            == Multiset::<RequestedRow>::empty() by {
            assert(cut[w][i].info == Reader { worker: w as usize });
        }
        items_without_rows_have_none(cut[w], of_reader);
    }
    only_one_item_has_rows(cut, of_list, reader);
    let own = cut[reader];
    assert forall|i: int| 0 <= i < own.len() implies of_reader(#[trigger] own[i])
        == numbered_rows_of()(own[i]) by {
        assert(own[i].info == Reader { worker: reader as usize });
    }
    same_rows_of_each(own, of_reader, own, numbered_rows_of());
    let plain = without_info(own);
    let lists = plain.map_values(|range: DecodeRange| rows_of_range(range));
    a_flat_list_has_the_items_of_each(lists);
    assert forall|i: int| 0 <= i < lists.len() implies items_of()(#[trigger] lists[i])
        == numbered_rows_of()(own[i]) by {}
    same_rows_of_each(lists, items_of(), own, numbered_rows_of());
}

/// A numbered row is in the ranges that the workers took as often as its reader asked for it:
/// once at most, and once when `is_finished`. Its reader is the worker that its row group
/// belongs to.
proof fn a_taken_row_arrives_once(
    cut: Seq<Seq<ReadRange>>,
    taken: Seq<Seq<ReadRange>>,
    requests: Seq<Seq<Request>>,
    row: RequestedRow,
    is_finished: bool,
)
    requires
        0 < cut.len() <= usize::MAX,
        are_cut_for(cut, requests, is_finished),
        arrives_at_any_worker(cut, taken, is_finished),
        forall|w: int, i: int|
            0 <= w < taken.len() && 0 <= i < taken[w].len() ==> is_read_for_share(
                #[trigger] taken[w][i],
                cut.len() as int,
            ),
    ensures
        ({
            let count = number_rows_of_ranges(taken.flatten_alt()).to_multiset().count(row);
            let reader = row.request.row_group % (cut.len() as int);
            let is_requested = requests[reader].contains(row.request) && is_from_table(row);
            &&& count <= if is_requested { 1nat } else { 0 }
            &&& is_finished && is_requested ==> count == 1
        }),
{
    let worker_count = cut.len() as int;
    let reader = row.request.row_group % worker_count;
    vstd::arithmetic::div_mod::lemma_mod_bound(row.request.row_group, worker_count);
    let all_taken = taken.flatten_alt();
    let all_cut = cut.flatten_alt();
    let of_reader = rows_read_by(reader);
    let lists = all_taken.map_values(|range: ReadRange| rows_of_range(range.item));
    a_flat_list_has_the_items_of_each(lists);
    assert forall|i: int| 0 <= i < lists.len() implies items_of()(#[trigger] lists[i])
        == numbered_rows_of()(all_taken[i]) by {}
    same_rows_of_each(lists, items_of(), all_taken, numbered_rows_of());
    assert forall|i: int| 0 <= i < all_taken.len() implies numbered_rows_of()(
        #[trigger] all_taken[i],
    ).count(row) == of_reader(all_taken[i]).count(row) by {
        let range = all_taken[i];
        each_item_is_in_a_list(taken, i);
        let (w, j) = choose|w: int, j: int|
            0 <= w < taken.len() && 0 <= j < taken[w].len() && #[trigger] taken[w][j]
                == all_taken[i];
        assert(is_read_for_share(taken[w][j], worker_count));
        if range.info.worker != reader {
            let numbered = rows_of_range(range.item);
            if numbered.to_multiset().count(row) > 0 {
                assert(numbered.contains(row));
                let k = numbered.index_of(row);
                assert(numbered[k].request == range.item.request());
                assert(false);
            }
        }
    }
    same_count_of_each(all_taken, numbered_rows_of(), of_reader, row);
    fewer_items_have_fewer_rows(all_taken, all_cut, of_reader);
    if is_finished {
        fewer_items_have_fewer_rows(all_cut, all_taken, of_reader);
        assert(rows_of_items(all_taken, of_reader) =~= rows_of_items(all_cut, of_reader));
    }
    rows_cut_by_a_reader(cut, reader);
    let cut_rows = rows_of_ranges(without_info(cut[reader])).to_multiset();
    assert(arrive_once(cut_rows, requests[reader], is_finished));
    assert(rows_of_items(all_taken, of_reader).count(row) <= cut_rows.count(row));
}

/// A numbered row is once among the numbered rows of the table if it is a row of a row group
/// of the table, and else never.
proof fn a_table_row_is_numbered_once(table: ParquetTable, columns: Seq<usize>, row: RequestedRow)
    requires
        has_readable_columns(table.column_types(), columns),
    ensures
        number_row_groups(table, columns).flatten_alt().to_multiset().count(row)
            == if is_row_group_request(table, columns)(row.request) && is_from_table(row) {
            1nat
        } else {
            0
        },
{
    let numbered = number_row_groups(table, columns);
    if is_row_group_request(table, columns)(row.request) {
        let row_group = choose|row_group: int|
            0 <= row_group < table.rows_by_row_group().len() && row.request
                == #[trigger] request_row_group(table, row_group, columns);
        let request = request_row_group(table, row_group, columns);
        let rows = table.rows_by_row_group()[row_group];
        let list = numbered[row_group];
        assert forall|other: int| 0 <= other < numbered.len() && other != row_group implies !(
        #[trigger] numbered[other]).contains(row) by {
            if numbered[other].contains(row) {
                let k = numbered[other].index_of(row);
                assert(numbered[other][k].request.row_group == other);
            }
        }
        item_is_only_in_its_list(numbered, row_group, row);
        rows_have_their_types(&table);
        assert forall|i: int| 0 <= i < rows.len() implies is_from_table(#[trigger] list[i]) by {
            whole_columns_are_picked(columns, rows[i]);
        }
        assert(list.no_duplicates());
        list.lemma_multiset_has_no_duplicates();
        if is_from_table(row) {
            whole_columns_are_picked(columns, rows[row.index]);
            assert(list[row.index] =~= row);
            assert(list.contains(row));
        } else if list.contains(row) {
            assert(is_from_table(list[list.index_of(row)]));
        }
    } else {
        assert forall|other: int| 0 <= other < numbered.len() implies !(
        #[trigger] numbered[other]).contains(row) by {
            if numbered[other].contains(row) {
                let k = numbered[other].index_of(row);
                assert(numbered[other][k].request == request_row_group(table, other, columns));
            }
        }
        item_is_only_in_its_list(numbered, -1, row);
    }
}

/// Without their numbers, the numbered rows of the table are its rows.
proof fn numbered_table_rows_are_the_rows(table: ParquetTable, columns: Seq<usize>)
    ensures
        rows_of_items(number_row_groups(table, columns).flatten_alt(), row_of())
            == rows_with_columns(table.rows_by_row_group(), columns),
{
    let row_groups = table.rows_by_row_group();
    let numbered = number_row_groups(table, columns);
    rows_of_lists(numbered, row_of());
    assert forall|i: int| 0 <= i < numbered.len() implies rows_of_items(
        #[trigger] numbered[i],
        row_of(),
    ) == pick_from_each(row_groups[i], columns).to_multiset() by {
        numbered_rows_are_the_rows(
            request_row_group(table, i, columns),
            0,
            pick_from_each(row_groups[i], columns),
        );
    }
    same_rows_of_each(
        numbered,
        |rows: Seq<RequestedRow>| rows_of_items(rows, row_of()),
        row_groups,
        |rows: Seq<Row>| pick_from_each(rows, columns).to_multiset(),
    );
}

/// Whether the workers asked for every row group that holds a wanted row: each for the row
/// groups that belong to it.
pub open spec fn are_wanted_rows_requested(
    requests: Seq<Seq<Request>>,
    table: ParquetTable,
    columns: Seq<usize>,
    is_wanted: spec_fn(Row) -> bool,
) -> bool {
    forall|row_group: int, i: int|
        0 <= row_group < table.rows_by_row_group().len() && 0 <= i
            < table.rows_by_row_group()[row_group].len() && is_wanted(
            pick_columns(#[trigger] table.rows_by_row_group()[row_group][i], columns),
        ) ==> requests[row_group % (requests.len() as int)].contains(
            request_row_group(table, row_group, columns),
        )
}

/// The rows of the ranges that the workers took are rows of the table, none twice, if each
/// range was read by the worker that its row group belongs to. When the scan is finished and
/// the workers asked for every row group with a wanted row, all wanted rows are there.
pub proof fn taken_rows_are_wanted_table_rows(
    table: ParquetTable,
    columns: Seq<usize>,
    requests: Seq<Seq<Request>>,
    cut: Seq<Seq<ReadRange>>,
    taken: Seq<Seq<ReadRange>>,
    is_wanted: spec_fn(Row) -> bool,
    is_finished: bool,
)
    requires
        has_readable_columns(table.column_types(), columns),
        requests.len() <= usize::MAX,
        requests.len() == 0 ==> forall|row_group: int|
            0 <= row_group < table.rows_by_row_group().len()
                ==> (#[trigger] table.rows_by_row_group()[row_group]).len() == 0,
        are_requests_of_row_groups(requests, table, columns),
        are_cut_for(cut, requests, is_finished),
        arrives_at_any_worker(cut, taken, is_finished),
        forall|w: int, i: int|
            0 <= w < taken.len() && 0 <= i < taken[w].len() ==> is_read_for_share(
                #[trigger] taken[w][i],
                requests.len() as int,
            ),
        is_finished ==> are_wanted_rows_requested(requests, table, columns, is_wanted),
    ensures
        ({
            let rows = rows_of_items(taken.flatten_alt(), rows_of_read_range());
            let all = rows_with_columns(table.rows_by_row_group(), columns);
            &&& rows.subset_of(all)
            &&& is_finished ==> rows.filter(is_wanted) == all.filter(is_wanted)
        }),
{
    let row_groups = table.rows_by_row_group();
    let all_taken = taken.flatten_alt();
    let rows = rows_of_items(all_taken, rows_of_read_range());
    let all = rows_with_columns(row_groups, columns);
    if requests.len() == 0 {
        assert(all_taken =~= Seq::<ReadRange>::empty());
        let picked = |rows: Seq<Row>| pick_from_each(rows, columns).to_multiset();
        assert forall|i: int| 0 <= i < row_groups.len() implies picked(#[trigger] row_groups[i])
            == Multiset::<Row>::empty() by {
            assert(pick_from_each(row_groups[i], columns) =~= Seq::<Row>::empty());
        }
        items_without_rows_have_none(row_groups, picked);
        assert(rows.filter(is_wanted) =~= all.filter(is_wanted));
    } else {
        let worker_count = requests.len() as int;
        let lists = all_taken.map_values(|range: ReadRange| rows_of_range(range.item));
        let arrived = number_rows_of_ranges(all_taken);
        let table_rows = number_row_groups(table, columns).flatten_alt();
        let numbered_rows = |rows: Seq<RequestedRow>| rows_of_items(rows, row_of());
        rows_of_lists(lists, row_of());
        assert forall|i: int| 0 <= i < lists.len() implies numbered_rows(#[trigger] lists[i])
            == rows_of_read_range()(all_taken[i]) by {
            let range = all_taken[i].item;
            numbered_rows_are_the_rows(range.request(), range.first_row(), range.requested_rows());
        }
        same_rows_of_each(lists, numbered_rows, all_taken, rows_of_read_range());
        assert(rows == rows_of_items(arrived, row_of()));
        numbered_table_rows_are_the_rows(table, columns);
        assert forall|row: RequestedRow| #[trigger]
            arrived.to_multiset().count(row) <= table_rows.to_multiset().count(row) by {
            a_taken_row_arrives_once(cut, taken, requests, row, is_finished);
            a_table_row_is_numbered_once(table, columns, row);
            let reader = row.request.row_group % worker_count;
            if requests[reader].contains(row.request) {
                let k = requests[reader].index_of(row.request);
                assert(is_row_group_request(table, columns)(requests[reader][k]));
            }
        }
        fewer_items_have_fewer_rows(arrived, table_rows, row_of());
        if is_finished {
            let is_included = |row: RequestedRow| is_wanted(row.row);
            let wanted_of = |row: RequestedRow| row_of()(row).filter(is_wanted);
            let some_arrived = arrived.filter(is_included);
            let some_table_rows = table_rows.filter(is_included);
            filtering_a_list_filters_its_bag(arrived, is_included);
            filtering_a_list_filters_its_bag(table_rows, is_included);
            assert forall|row: RequestedRow| #[trigger]
                some_table_rows.to_multiset().count(row) <= some_arrived.to_multiset().count(
                    row,
                ) by {
                a_taken_row_arrives_once(cut, taken, requests, row, is_finished);
                a_table_row_is_numbered_once(table, columns, row);
                if is_included(row) && table_rows.to_multiset().count(row) > 0 {
                    let row_group = choose|row_group: int|
                        0 <= row_group < row_groups.len() && row.request
                            == #[trigger] request_row_group(table, row_group, columns);
                    let source = row_groups[row_group][row.index];
                    rows_have_their_types(&table);
                    whole_columns_are_picked(columns, source);
                    assert(row.row == pick_columns(source, columns));
                    assert(requests[row_group % worker_count].contains(row.request));
                }
            }
            assert(some_arrived.to_multiset() =~= some_table_rows.to_multiset());
            assert forall|row: RequestedRow| !is_included(row) implies #[trigger] wanted_of(row)
                == Multiset::<Row>::empty() by {
                assert(wanted_of(row) =~= Multiset::<Row>::empty());
            }
            items_without_rows_do_not_matter(some_arrived, arrived, is_included, wanted_of);
            items_without_rows_do_not_matter(some_table_rows, table_rows, is_included, wanted_of);
            fewer_items_have_fewer_rows(some_arrived, some_table_rows, wanted_of);
            fewer_items_have_fewer_rows(some_table_rows, some_arrived, wanted_of);
            assert(rows_of_items(arrived, wanted_of) =~= rows_of_items(table_rows, wanted_of));
            filtering_each_item_filters_all(arrived, row_of(), is_wanted);
            filtering_each_item_filters_all(table_rows, row_of(), is_wanted);
        }
    }
}

} // verus!
