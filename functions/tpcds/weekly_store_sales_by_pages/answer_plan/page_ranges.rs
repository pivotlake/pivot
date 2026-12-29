//! A scan of all rows of a table that hands out the ranges of rows with their stored pages, for
//! operators that decode the pages themselves.
//!
//! `read_ranges` is the chain of the ranges. `read_ranges_with` adds an operator of each worker
//! that takes the ranges, and says which rows all of them stand for by the end.

use sql_semantics::examples::read_pages::row_groups::{
    ask_for_row_groups, numbered_rows_are_the_rows, received_rows_are_table_rows,
    request_row_group, request_row_groups, row_of,
};
use sql_semantics::examples::return_rows::pages_return;
use sql_semantics::examples::scan_table::rows_with_columns;
use sql_semantics::facts::arrivals::{a_list_is_part_of_all, each_item_is_in_a_list};
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, fewer_rows_of_each, rows_of_items, rows_of_lists,
    same_rows_of_each,
};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, definitions_of, operator_can_send, operators_can_send, worker_count,
};
use sql_semantics::pipeline::channels::{
    Channels, WorkerIdOutputSpec, arrives_at_any_worker, arrives_at_its_worker,
};
use sql_semantics::pipeline::operator::{
    OperatorDefinition, UnaryFactorySpec, UnarySpec, builds, create_error, is_proved,
};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::scan::predicate::conditions_of;
use sql_semantics::scan::request_injector::{RequestInjector, RequestPlan, are_handed_out};
use sql_semantics::scan::scan_operators::{
    PageOfRequest, RowsToDecode, are_pages_of, cuts_requests, range_cutter_is_proved,
    requests_of_pages, rows_of_range, rows_of_ranges,
};
use sql_semantics::scan::stored_pages::{range_is_from_table, value_in_table};
use sql_semantics::scan::table_reads::{
    ReadRequest, Request, RequestedRow, arrive_once, can_be_read, is_from_table, requests_of,
};
use sql_semantics::sql::value::{Row, Rows};
use dispatch::{
    DataFlowDispatcher, UnaryError, UnaryFactory, return_to_worker_mpsc, stealable_fifo,
};
use parquet_engine::{
    DecodeRange, DecompressedPage, ParquetTable, RangeCutterFactory, RowSelection,
    WorkerAllocator,
};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The rows that a range stands for.
pub open spec fn range_rows() -> spec_fn(DecodeRange) -> Rows {
    |range: DecodeRange| range.requested_rows().to_multiset()
}

/// Whether a range that has rows is for `columns` of all rows of a row group of `table`.
pub open spec fn is_range_of(range: DecodeRange, table: ParquetTable, columns: Seq<usize>) -> bool {
    range.requested_rows().len() > 0 ==> exists|row_group: int|
        {
            &&& 0 <= row_group < table.rows_by_row_group().len()
            &&& range.request() == #[trigger] request_row_group(table, row_group, columns)
        }
}

/// Whether `ranges`, by worker, are ranges of the rows of `table`: none of its rows is in two
/// of them, and each is in one when `is_finished`.
pub open spec fn are_ranges_of(
    ranges: Seq<Seq<DecodeRange>>,
    table: ParquetTable,
    columns: Seq<usize>,
    is_finished: bool,
) -> bool {
    let rows = rows_of_items(ranges.flatten_alt(), range_rows());
    let all = rows_with_columns(table.rows_by_row_group(), columns);
    &&& forall|w: int, i: int|
        0 <= w < ranges.len() && 0 <= i < ranges[w].len() ==> is_range_of(
            #[trigger] ranges[w][i],
            table,
            columns,
        )
    &&& rows.subset_of(all)
    &&& is_finished ==> rows == all
}

/// What the range cutters do, by worker.
spec fn cutter_definitions(worker_count: nat) -> Seq<
    OperatorDefinition<DecompressedPage, DecodeRange>,
> {
    Seq::new(worker_count, |w: int| cuts_requests(seq![]))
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
proof fn a_range_is_for_a_request(
    ranges: Seq<Seq<DecodeRange>>,
    requests: Seq<Seq<Request>>,
    w: int,
    i: int,
) -> (found: (int, int))
    requires
        ranges.len() == requests.len(),
        forall|w: int|
            0 <= w < ranges.len() ==> arrive_once(
                rows_of_ranges(#[trigger] ranges[w]).to_multiset(),
                requests[w],
                false,
            ),
        0 <= w < ranges.len(),
        0 <= i < ranges[w].len(),
        ranges[w][i].requested_rows().len() > 0,
    ensures
        0 <= found.0 < requests.len(),
        0 <= found.1 < requests[found.0].len(),
        requests[found.0][found.1] == ranges[w][i].request(),
{
    let range = ranges[w][i];
    let lists = ranges[w].map_values(|range: DecodeRange| rows_of_range(range));
    assert(lists[i] == rows_of_range(range));
    a_list_is_part_of_all(lists, i, 0);
    let row = rows_of_range(range)[0];
    assert(rows_of_ranges(ranges[w]).to_multiset().count(row) > 0);
    assert(requests[w].contains(row.request));
    (w, requests[w].index_of(row.request))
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

/// Ranges that arrive at any worker are ranges of the same rows.
pub proof fn arrived_ranges_are_ranges_of(
    cut: Seq<Seq<DecodeRange>>,
    taken: Seq<Seq<DecodeRange>>,
    table: ParquetTable,
    columns: Seq<usize>,
    is_finished: bool,
)
    requires
        are_ranges_of(cut, table, columns, is_finished),
        arrives_at_any_worker(cut, taken, is_finished),
    ensures
        are_ranges_of(taken, table, columns, is_finished),
{
    assert forall|w: int, i: int| 0 <= w < taken.len() && 0 <= i < taken[w].len() implies is_range_of(
        #[trigger] taken[w][i],
        table,
        columns,
    ) by {
        let range = taken[w][i];
        a_list_is_part_of_all(taken, w, i);
        assert(taken.flatten_alt().to_multiset().contains(range));
        assert(cut.flatten_alt().to_multiset().contains(range));
        each_item_is_in_a_list(cut, cut.flatten_alt().index_of(range));
    }
    fewer_items_have_fewer_rows(taken.flatten_alt(), cut.flatten_alt(), range_rows());
    if is_finished {
        fewer_items_have_fewer_rows(cut.flatten_alt(), taken.flatten_alt(), range_rows());
        assert(rows_of_items(cut.flatten_alt(), range_rows()) =~= rows_of_items(
            taken.flatten_alt(),
            range_rows(),
        ));
    }
}

/// Every row of a range of the table is one of the rows with its columns.
pub proof fn a_range_has_rows_of_the_table(
    ranges: Seq<Seq<DecodeRange>>,
    table: ParquetTable,
    columns: Seq<usize>,
    w: int,
    i: int,
    row: int,
)
    requires
        are_ranges_of(ranges, table, columns, false),
        0 <= w < ranges.len(),
        0 <= i < ranges[w].len(),
        0 <= row < ranges[w][i].requested_rows().len(),
    ensures
        rows_with_columns(table.rows_by_row_group(), columns).count(
            ranges[w][i].requested_rows()[row],
        ) > 0,
{
    let range = ranges[w][i];
    let all = ranges.flatten_alt();
    a_list_is_part_of_all(ranges, w, i);
    let k = all.index_of(range);
    let one = seq![range];
    assert(one.to_multiset().count(range) == 1) by {
        assert(one =~= Seq::<DecodeRange>::empty().push(range));
    }
    assert forall|other: DecodeRange| #[trigger]
        one.to_multiset().count(other) <= all.to_multiset().count(other) by {
        if one.to_multiset().count(other) > 0 {
            assert(one.contains(other));
            assert(other == range);
            assert(all.to_multiset().contains(range));
        }
    }
    fewer_items_have_fewer_rows(one, all, range_rows());
    assert(rows_of_items(one, range_rows()) =~= range_rows()(range)) by {
        assert(one.drop_last() =~= Seq::<DecodeRange>::empty());
        reveal_with_fuel(rows_of_items, 2);
    }
    assert(range.requested_rows().to_multiset().count(range.requested_rows()[row]) > 0);
}

/// The ranges of `columns` of all rows of `table`, each with the pages that its rows are in. A
/// range goes to the worker that read its pages; hand them on with channels that any worker
/// can take from.
pub fn read_ranges(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
) -> (ranges: BoxedChain<DecodeRange>)
    requires
        columns.len() > 0,
        has_readable_columns(table.column_types(), columns@),
    ensures
        ranges.worker_count() == worker_count(*dispatcher),
        forall|cut: Seq<Seq<DecodeRange>>, is_finished: bool| #[trigger]
            ranges.can_send(cut, is_finished) ==> {
                &&& cut.len() == ranges.worker_count()
                &&& are_ranges_of(cut, **table, columns@, is_finished)
            },
{
    let ghost read = columns@;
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
        assert forall|w: int, i: int|
            0 <= w < requests.len() && 0 <= i < requests[w].len() implies {
            &&& can_be_read(#[trigger] requests[w][i])
            &&& plan.initial_requests.contains(requests[w][i])
        } by {
            assert(plan.initial_requests.contains(requests[w][i]));
        }
    }
    let pages = injector.read_pages(dispatcher);
    let worker_count = pages.dispatcher().worker_count();
    let no_conditions = Arc::new(Vec::new());
    let ghost cutter_work = cutter_definitions(worker_count as nat);
    let mut cutters: Vec<RangeCutterFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            cutters.len() == worker,
            cutter_work == cutter_definitions(worker_count as nat),
            no_conditions@.len() == 0,
            forall|w: int|
                0 <= w < cutters.len() ==> builds(#[trigger] cutters[w], cutter_work[w]),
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
    }
    let page_channels = return_to_worker_mpsc(worker_count);
    proof {
        range_cutter_is_proved();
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
            &&& cut.len() == ranges.worker_count()
            &&& are_ranges_of(cut, **table, read, is_finished)
        } by {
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
            assert forall|w: int| 0 <= w < cut.len() implies arrive_once(
                rows_of_ranges(#[trigger] cut[w]).to_multiset(),
                requests[w],
                is_finished,
            ) by {
                a_cutter_sends_requested_rows(sent, read_pages, cut, requests, w, is_finished);
            }
            assert forall|w: int, i: int| 0 <= w < cut.len() && 0 <= i < cut[w].len() implies is_range_of(
                #[trigger] cut[w][i],
                **table,
                read,
            ) by {
                if cut[w][i].requested_rows().len() > 0 {
                    let (v, k) = a_range_is_for_a_request(cut, requests, w, i);
                    assert(plan.initial_requests.contains(requests[v][k]));
                    let at = plan.initial_requests.index_of(requests[v][k]);
                    let row_group = plan.initial_requests[at].row_group;
                    assert(cut[w][i].request() == request_row_group(**table, row_group, read));
                }
            }
            numbers_do_not_matter(cut);
            let received = cut.map_values(|ranges: Seq<DecodeRange>| rows_of_ranges(ranges));
            received_rows_are_table_rows(**table, read, plan, requests, received, is_finished);
        }
    }
    ranges
}

/// What all operators send stands for the rows of what they took in, if that holds for each of
/// them: `rows_in` says which rows an item that is sent stands for.
pub proof fn operators_send_the_rows<T>(
    definitions: Seq<OperatorDefinition<DecodeRange, T>>,
    taken: Seq<Seq<DecodeRange>>,
    sent: Seq<Seq<T>>,
    rows_in: spec_fn(T) -> Rows,
    is_finished: bool,
)
    requires
        operators_can_send(definitions, taken, sent, is_finished),
        sends_rows_of_ranges(definitions, rows_in),
    ensures
        ({
            let rows = rows_of_items(sent.flatten_alt(), rows_in);
            let rows_taken = rows_of_items(taken.flatten_alt(), range_rows());
            &&& rows.subset_of(rows_taken)
            &&& is_finished ==> rows == rows_taken
        }),
{
    let rows_of_sent = |items: Seq<T>| rows_of_items(items, rows_in);
    let rows_of_taken = |items: Seq<DecodeRange>| rows_of_items(items, range_rows());
    assert forall|w: int| 0 <= w < sent.len() implies {
        &&& rows_of_sent(#[trigger] sent[w]).subset_of(rows_of_taken(taken[w]))
        &&& is_finished ==> rows_of_sent(sent[w]) == rows_of_taken(taken[w])
    } by {
        assert(operator_can_send(definitions[w], taken[w], sent[w], is_finished));
    }
    rows_of_lists(sent, rows_in);
    rows_of_lists(taken, range_rows());
    fewer_rows_of_each(sent, rows_of_sent, taken, rows_of_taken);
    if is_finished {
        same_rows_of_each(sent, rows_of_sent, taken, rows_of_taken);
    }
}

/// Whether what each of the operators sends stands for rows of the ranges that it took in,
/// and for all of them by the end.
pub open spec fn sends_rows_of_ranges<T>(
    definitions: Seq<OperatorDefinition<DecodeRange, T>>,
    rows_in: spec_fn(T) -> Rows,
) -> bool {
    forall|w: int, taken: Seq<DecodeRange>, sent: Seq<T>, is_finished: bool|
        0 <= w < definitions.len() && #[trigger] operator_can_send(
            definitions[w],
            taken,
            sent,
            is_finished,
        ) ==> {
            let rows = rows_of_items(sent, rows_in);
            let rows_taken = rows_of_items(taken, range_rows());
            &&& rows.subset_of(rows_taken)
            &&& is_finished ==> rows == rows_taken
        }
}

/// Whether an operator with `definition` takes every range of `columns` of `table`.
pub open spec fn accepts_ranges_of<T>(
    definition: OperatorDefinition<DecodeRange, T>,
    table: ParquetTable,
    columns: Seq<usize>,
) -> bool {
    forall|earlier: Seq<DecodeRange>, range: DecodeRange|
        is_range_of(range, table, columns) && (forall|row: int|
            0 <= row < range.requested_rows().len() ==> rows_with_columns(
                table.rows_by_row_group(),
                columns,
            ).count(#[trigger] range.requested_rows()[row]) > 0) ==> #[trigger] (definition.accepts)(
            earlier,
            range,
        )
}

/// Reads `columns` of all rows of `table` with the operators that `factories` build, one for
/// each worker, which decode the pages themselves. What they send stands for the rows of the
/// table: `rows_in` says for which rows an item does.
pub fn read_ranges_with<T: Send + 'static, F: UnaryFactory<DecodeRange, T>>(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    factories: Vec<F>,
    rows_in: Ghost<spec_fn(T) -> Rows>,
) -> (items: BoxedChain<T>)
    requires
        columns.len() > 0,
        has_readable_columns(table.column_types(), columns@),
        is_proved::<DecodeRange, T, F::Unary>(),
        factories.len() == worker_count(*dispatcher),
        forall|w: int| 0 <= w < factories.len() ==> (#[trigger] factories[w]).can_build(),
        forall|w: int|
            0 <= w < factories.len() ==> accepts_ranges_of(
                (#[trigger] factories[w]).definition(),
                **table,
                columns@,
            ),
        sends_rows_of_ranges(definitions_of(factories@), rows_in@),
    ensures
        items.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<T>>, is_finished: bool| #[trigger]
            items.can_send(sent, is_finished) ==> {
                let rows = rows_of_items(sent.flatten_alt(), rows_in@);
                let all = rows_with_columns(table.rows_by_row_group(), columns@);
                &&& sent.len() == items.worker_count()
                &&& rows.subset_of(all)
                &&& is_finished ==> rows == all
                &&& exists|taken: Seq<Seq<DecodeRange>>|
                    {
                        &&& are_ranges_of(taken, **table, columns@, is_finished)
                        &&& #[trigger] operators_can_send(
                            definitions_of(factories@),
                            taken,
                            sent,
                            is_finished,
                        )
                    }
            },
{
    let ghost read = columns@;
    let ghost definitions = definitions_of(factories@);
    let ranges = read_ranges(dispatcher, table, columns);
    let range_channels = stealable_fifo(ranges.dispatcher().topology());
    proof {
        assert forall|
            cut: Seq<Seq<DecodeRange>>,
            taken: Seq<Seq<DecodeRange>>,
            w: int,
            i: int,
        |
            cut.len() == ranges.worker_count() && ranges.can_send(cut, false)
                && #[trigger] range_channels.can_deliver(cut, taken, false) && 0 <= w < taken.len()
                && 0 <= i < taken[w].len() implies (factories[w].definition().accepts)(
            taken[w].take(i),
            #[trigger] taken[w][i],
        ) by {
            assert(arrives_at_any_worker(cut, taken, false));
            arrived_ranges_are_ranges_of(cut, taken, **table, read, false);
            let range = taken[w][i];
            assert forall|row: int| 0 <= row < range.requested_rows().len() implies rows_with_columns(
                table.rows_by_row_group(),
                read,
            ).count(#[trigger] range.requested_rows()[row]) > 0 by {
                a_range_has_rows_of_the_table(taken, **table, read, w, i, row);
            }
            assert(accepts_ranges_of(factories[w].definition(), **table, read));
        }
    }
    let items = ranges.chain(range_channels, factories).boxed();
    proof {
        assert forall|sent: Seq<Seq<T>>, is_finished: bool| #[trigger]
            items.can_send(sent, is_finished) implies {
            let rows = rows_of_items(sent.flatten_alt(), rows_in@);
            let all = rows_with_columns(table.rows_by_row_group(), read);
            &&& sent.len() == items.worker_count()
            &&& rows.subset_of(all)
            &&& is_finished ==> rows == all
            &&& exists|taken: Seq<Seq<DecodeRange>>|
                {
                    &&& are_ranges_of(taken, **table, read, is_finished)
                    &&& #[trigger] operators_can_send(definitions, taken, sent, is_finished)
                }
        } by {
            let (cut, taken) = choose|cut: Seq<Seq<DecodeRange>>, taken: Seq<Seq<DecodeRange>>|
                {
                    &&& cut.len() == ranges.worker_count()
                    &&& #[trigger] ranges.can_send(cut, is_finished)
                    &&& #[trigger] range_channels.can_deliver(cut, taken, is_finished)
                    &&& operators_can_send(definitions, taken, sent, is_finished)
                };
            assert(arrives_at_any_worker(cut, taken, is_finished));
            arrived_ranges_are_ranges_of(cut, taken, **table, read, is_finished);
            operators_send_the_rows(definitions, taken, sent, rows_in@, is_finished);
        }
    }
    items
}

/// The rows of a range follow each other in their row group, from `first` on.
pub open spec fn has_positions_from(range: DecodeRange, first: int, count: int) -> bool {
    &&& count == range.requested_rows().len()
    &&& 0 <= first
    &&& first + count <= range.request().row_group_rows().len()
    &&& first + count <= usize::MAX
    &&& forall|i: int|
        0 <= i < count ==> #[trigger] range.request().positions[range.first_row() + i] == first + i
}

/// Where the first row of a range is in its row group, and how many rows the range has. Fails
/// if its rows do not follow each other there.
pub fn find_positions(range: &DecodeRange) -> (result: Result<(usize, usize), UnaryError>)
    ensures
        result matches Ok((first, count)) ==> has_positions_from(*range, first as int, count as int),
{
    proof {
        range_is_from_table(range);
    }
    let rows = range.rows_of_request();
    let count = (rows.end - rows.start) as usize;
    if count == 0 {
        return Ok((0, 0));
    }
    let first = match range.metadata().selection() {
        RowSelection::All => rows.start as usize,
        RowSelection::Range(selected) => {
            let Some(first) = selected.start.checked_add(rows.start) else {
                return Err(create_error("a row is not in its row group"));
            };
            first as usize
        },
        RowSelection::Indices(_) => {
            return Err(create_error("the rows of a range do not follow each other"));
        },
    };
    if first > usize::MAX - count {
        return Err(create_error("a row group has more rows than can be counted"));
    }
    proof {
        let request = range.request();
        assert(request.positions[range.first_row() + count - 1] == first + count - 1);
    }
    Ok((first, count))
}

/// A row of a range has what the table has at its position, in each column.
pub proof fn a_row_has_the_values_of_its_position(range: DecodeRange, i: int, column: int)
    requires
        0 <= i < range.requested_rows().len(),
        0 <= column < range.request().columns.len(),
    ensures
        range.requested_rows()[i][column] == value_in_table(
            range,
            column,
            range.request().positions[range.first_row() + i],
        ),
{
    range_is_from_table(&range);
    let requested = RequestedRow {
        request: range.request(),
        index: range.first_row() + i,
        row: range.requested_rows()[i],
    };
    assert(is_from_table(requested));
}

} // verus!
