//! A scan of all rows of a table, for the operators of a query to be chained to.

use super::locate_rows::LocatedBatch;
#[cfg(verus_only)]
use super::locate_rows::{
    are_located_for, rows_of_batch, rows_of_batches, rows_of_one_batch, rows_of_two_located_lists,
};
use super::return_rows::turn_pages_into_rows;
#[cfg(verus_only)]
use super::return_rows::{names_a_worker, rows_are_at_their_reader};
#[cfg(verus_only)]
use crate::facts::arrivals::{all_items_arrive, each_item_is_in_a_list};
#[cfg(verus_only)]
use crate::facts::projected_rows::{project_both, project_each, read_columns};
#[cfg(verus_only)]
use crate::facts::row_bags::{
    fewer_items_have_fewer_rows, item_is_only_in_its_list, rows_of_items, rows_of_lists,
};
#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, has_columns, pick_columns};
use crate::pipeline::chain::Chain;
#[cfg(verus_only)]
use crate::pipeline::chain::{ReturnsToWorker, arrives_at_its_worker};
#[cfg(verus_only)]
use crate::query::table_rows;
#[cfg(verus_only)]
use crate::scan::request_injector::{RequestPlan, are_handed_out};
use crate::scan::scan_operators::Table;
use crate::scan::table_reads::{ReadRequest, RowSelection};
#[cfg(verus_only)]
use crate::scan::table_reads::{
    Request, RequestedRow, arrive_once, can_be_read, is_from_table, number_rows, view_requests,
};
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, project};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The rows of a batch, which are in no order.
pub open spec fn rows_in<B: Batch>() -> spec_fn(LocatedBatch<B>) -> Rows {
    |located: LocatedBatch<B>| located.batch.rows().to_multiset()
}

pub open spec fn pick_from_each(rows: Seq<Row>, columns: Seq<usize>) -> Seq<Row> {
    rows.map_values(|row: Row| pick_columns(row, columns))
}

/// The values in `columns` of all rows of the table.
pub open spec fn rows_with_columns(table: Seq<Seq<Row>>, columns: Seq<usize>) -> Rows {
    rows_of_items(table, |rows: Seq<Row>| pick_from_each(rows, columns).to_multiset())
}

/// Asks for all rows of a row group.
spec fn request_for(table: Seq<Seq<Row>>, columns: Seq<usize>, row_group: int) -> Request {
    Request {
        table,
        row_group,
        columns,
        positions: Seq::new(table[row_group].len(), |position: int| position),
    }
}

/// Whether `requests` ask once for each of the first `row_group_count` row groups that has
/// rows.
spec fn ask_for_all(
    requests: Seq<ReadRequest>,
    table: Seq<Seq<Row>>,
    columns: Seq<usize>,
    row_group_count: int,
) -> bool {
    &&& forall|i: int|
        0 <= i < requests.len() ==> {
            let request = #[trigger] requests[i];
            &&& request.row_group < row_group_count
            &&& table[request.row_group as int].len() > 0
            &&& request.view_in(table) == request_for(table, columns, request.row_group as int)
        }
    &&& forall|i: int, j: int|
        0 <= i < j < requests.len() ==> (#[trigger] requests[i]).row_group < (
        #[trigger] requests[j]).row_group
    &&& forall|row_group: int|
        0 <= row_group < row_group_count && (#[trigger] table[row_group]).len() > 0 ==> exists|
            i: int,
        | 0 <= i < requests.len() && (#[trigger] requests[i]).row_group == row_group
}

fn request_all<T: Table>(table: &T, columns: &Vec<usize>) -> (requests: Vec<ReadRequest>)
    ensures
        ask_for_all(
            requests@,
            table.row_groups(),
            columns@,
            table.row_groups().len() as int,
        ),
{
    let ghost row_groups = table.row_groups();
    let mut requests: Vec<ReadRequest> = Vec::new();
    let row_group_count = table.count_row_groups();
    for row_group in 0..row_group_count
        invariant
            row_groups == table.row_groups(),
            row_group_count == row_groups.len(),
            ask_for_all(requests@, row_groups, columns@, row_group as int),
    {
        let ghost earlier = requests@;
        if table.count_rows(row_group) > 0 {
            let request = ReadRequest {
                row_group,
                columns: columns.clone(),
                selection: RowSelection::All,
            };
            assert(request.columns@ =~= columns@);
            requests.push(request);
            assert(requests[earlier.len() as int] == request);
        }
        proof {
            assert forall|i: int| 0 <= i < earlier.len() implies #[trigger] requests[i]
                == earlier[i] by {}
            assert forall|other: int|
                0 <= other < row_group + 1 && (#[trigger] row_groups[other]).len() > 0 implies exists|
                i: int,
            | 0 <= i < requests.len() && (#[trigger] requests[i]).row_group == other by {
                if other == row_group {
                    assert(requests[earlier.len() as int].row_group == other);
                } else {
                    let i = choose|i: int|
                        0 <= i < earlier.len() && (#[trigger] earlier[i]).row_group == other;
                    assert(requests[i].row_group == other);
                }
            }
        }
    }
    requests
}

proof fn requests_can_be_read(
    requests: Seq<ReadRequest>,
    table: Seq<Seq<Row>>,
    columns: Seq<usize>,
)
    requires
        ask_for_all(requests, table, columns, table.len() as int),
        columns.len() > 0,
        forall|row_group: int, row: int|
            0 <= row_group < table.len() && 0 <= row < table[row_group].len() ==> has_columns(
                #[trigger] table[row_group][row],
                columns,
            ),
    ensures
        forall|i: int|
            0 <= i < requests.len() ==> can_be_read(#[trigger] view_requests(requests, table)[i]),
        view_requests(requests, table).no_duplicates(),
{
    let viewed = view_requests(requests, table);
    assert forall|i: int| 0 <= i < requests.len() implies can_be_read(#[trigger] viewed[i]) by {
        assert(requests[i].view_in(table) == viewed[i]);
    }
    assert forall|i: int, j: int|
        0 <= i < viewed.len() && 0 <= j < viewed.len() && i != j implies viewed[i]
        != viewed[j] by {
        assert(viewed[i].row_group == requests[i].row_group);
        assert(viewed[j].row_group == requests[j].row_group);
    }
}

/// The rows of each row group, with their places.
spec fn requested_rows_of_table(table: Seq<Seq<Row>>, columns: Seq<usize>) -> Seq<
    Seq<RequestedRow>,
> {
    Seq::new(
        table.len(),
        |row_group: int|
            number_rows(
                request_for(table, columns, row_group),
                0,
                pick_from_each(table[row_group], columns),
            ),
    )
}

/// How often `row` is among the rows of the table with their places: once, if the table
/// holds it there.
proof fn count_in_table(table: Seq<Seq<Row>>, columns: Seq<usize>, row: RequestedRow)
    ensures
        requested_rows_of_table(table, columns).flatten_alt().to_multiset().count(row) == if 0
            <= row.request.row_group < table.len() && row.request == request_for(
            table,
            columns,
            row.request.row_group,
        ) && is_from_table(row) {
            1nat
        } else {
            0
        },
{
    let lists = requested_rows_of_table(table, columns);
    let row_group = row.request.row_group;
    assert forall|other: int|
        0 <= other < lists.len() && other != row_group implies !(#[trigger] lists[other]).contains(
        row,
    ) by {
        assert forall|i: int| 0 <= i < lists[other].len() implies lists[other][i] != row by {
            assert(lists[other][i].request.row_group == other);
        }
    }
    item_is_only_in_its_list(lists, row_group, row);
    if 0 <= row_group < table.len() {
        let list = lists[row_group];
        assert(list.no_duplicates()) by {
            assert forall|i: int, j: int|
                0 <= i < list.len() && 0 <= j < list.len() && i != j implies list[i]
                != list[j] by {
                assert(list[i].index == i && list[j].index == j);
            }
        }
        list.lemma_multiset_has_no_duplicates();
        let is_there = row.request == request_for(table, columns, row_group) && is_from_table(row);
        if is_there {
            assert(list[row.index] == row);
        } else if list.contains(row) {
            let i = list.index_of(row);
            assert(is_from_table(list[i]));
        }
    }
}

/// The row without its place, as a bag to add up.
spec fn only_row() -> spec_fn(RequestedRow) -> Rows {
    |row: RequestedRow| Multiset::singleton(row.row)
}

proof fn numbered_rows_are_the_rows(request: Request, first_row: int, rows: Seq<Row>)
    ensures
        rows_of_items(number_rows(request, first_row, rows), only_row()) == rows.to_multiset(),
    decreases rows.len(),
{
    let numbered = number_rows(request, first_row, rows);
    if rows.len() == 0 {
        assert(rows.to_multiset() =~= Multiset::empty());
    } else {
        numbered_rows_are_the_rows(request, first_row, rows.drop_last());
        assert(numbered.drop_last() =~= number_rows(request, first_row, rows.drop_last()));
        assert(rows =~= rows.drop_last().push(rows.last()));
        assert(rows_of_items(numbered, only_row()) =~= rows.to_multiset());
    }
}

/// Numbering the rows of the batches does not change which they are.
proof fn rows_of_batches_are_the_rows<B: Batch>(batches: Seq<LocatedBatch<B>>)
    ensures
        rows_of_items(rows_of_batches(batches), only_row()) == rows_of_items(
            batches,
            rows_in::<B>(),
        ),
    decreases batches.len(),
{
    if batches.len() == 0 {
        assert(rows_of_batches(batches) =~= Seq::empty());
    } else {
        let earlier = batches.drop_last();
        let last = batches.last();
        rows_of_batches_are_the_rows(earlier);
        assert(batches =~= earlier + seq![last]);
        rows_of_two_located_lists(earlier, seq![last]);
        rows_of_one_batch(last);
        crate::facts::row_bags::rows_of_both(rows_of_batches(earlier), rows_of_batch(last), only_row());
        numbered_rows_are_the_rows(
            last.location.request@,
            last.location.first_row as int,
            last.batch.rows(),
        );
    }
}

proof fn rows_of_table_are_the_rows(table: Seq<Seq<Row>>, columns: Seq<usize>)
    ensures
        rows_of_items(requested_rows_of_table(table, columns).flatten_alt(), only_row())
            == rows_with_columns(table, columns),
{
    let lists = requested_rows_of_table(table, columns);
    rows_of_lists(lists, only_row());
    assert forall|row_group: int| 0 <= row_group < table.len() implies rows_of_items(
        #[trigger] lists[row_group],
        only_row(),
    ) == pick_from_each(table[row_group], columns).to_multiset() by {
        numbered_rows_are_the_rows(
            request_for(table, columns, row_group),
            0,
            pick_from_each(table[row_group], columns),
        );
    }
    crate::facts::row_bags::same_rows_of_each(
        lists,
        |rows: Seq<RequestedRow>| rows_of_items(rows, only_row()),
        table,
        |rows: Seq<Row>| pick_from_each(rows, columns).to_multiset(),
    );
}

/// Where the batches would go if each returned to the worker it names.
spec fn return_batches<B: Batch>(sent: Seq<Seq<LocatedBatch<B>>>) -> Seq<Seq<LocatedBatch<B>>> {
    Seq::new(
        sent.len(),
        |w: int| sent.flatten_alt().filter(|located: LocatedBatch<B>| located.worker() == w),
    )
}

proof fn batches_can_return<B: Batch>(sent: Seq<Seq<LocatedBatch<B>>>, is_finished: bool)
    ensures
        arrives_at_its_worker(sent, return_batches(sent), is_finished),
{
    assert forall|w: int| 0 <= w < sent.len() implies (#[trigger] return_batches(
        sent,
    )[w]).to_multiset() == sent.flatten_alt().to_multiset().filter(
        |located: LocatedBatch<B>| located.worker() == w,
    ) by {
        crate::facts::row_bags::filtering_a_list_filters_its_bag(
            sent.flatten_alt(),
            |located: LocatedBatch<B>| located.worker() == w,
        );
    }
}

/// The rows that arrived are rows of the table, and all of them once the scan is done.
proof fn all_rows_arrive<B: Batch>(
    asked: Seq<ReadRequest>,
    table: Seq<Seq<Row>>,
    columns: Seq<usize>,
    plan: RequestPlan,
    requests: Seq<Seq<Request>>,
    received: Seq<Seq<LocatedBatch<B>>>,
    is_finished: bool,
)
    requires
        ask_for_all(asked, table, columns, table.len() as int),
        plan == (RequestPlan {
            table,
            initial_requests: view_requests(asked, table),
            can_follow: |request: Request| false,
        }),
        are_handed_out(plan, requests),
        received.len() == requests.len(),
        rows_are_at_their_reader(requests, received, is_finished),
    ensures
        ({
            let arrived = rows_of_items(received.flatten_alt(), rows_in::<B>());
            &&& arrived.subset_of(rows_with_columns(table, columns))
            &&& is_finished ==> arrived == rows_with_columns(table, columns)
        }),
{
    let lists = Seq::new(received.len(), |w: int| rows_of_batches(received[w]));
    let arrived = lists.flatten_alt();
    let expected = requested_rows_of_table(table, columns).flatten_alt();
    assert forall|row: RequestedRow| {
        &&& #[trigger] arrived.to_multiset().count(row) <= expected.to_multiset().count(row)
        &&& is_finished ==> arrived.to_multiset().count(row) == expected.to_multiset().count(row)
    } by {
        count_in_table(table, columns, row);
        only_its_reader_has_a_row(asked, table, columns, plan, requests, received, is_finished, row);
    }
    fewer_items_have_fewer_rows(arrived, expected, only_row());
    if is_finished {
        assert(arrived.to_multiset() =~= expected.to_multiset());
        fewer_items_have_fewer_rows(expected, arrived, only_row());
    }
    rows_of_table_are_the_rows(table, columns);
    rows_of_lists(lists, only_row());
    rows_of_lists(received, rows_in::<B>());
    assert forall|w: int| 0 <= w < received.len() implies rows_of_items(
        #[trigger] lists[w],
        only_row(),
    ) == rows_of_items(received[w], rows_in::<B>()) by {
        rows_of_batches_are_the_rows(received[w]);
    }
    crate::facts::row_bags::same_rows_of_each(
        lists,
        |rows: Seq<RequestedRow>| rows_of_items(rows, only_row()),
        received,
        |batches: Seq<LocatedBatch<B>>| rows_of_items(batches, rows_in::<B>()),
    );
}

/// How often `row` arrived, over all workers.
proof fn only_its_reader_has_a_row<B: Batch>(
    asked: Seq<ReadRequest>,
    table: Seq<Seq<Row>>,
    columns: Seq<usize>,
    plan: RequestPlan,
    requests: Seq<Seq<Request>>,
    received: Seq<Seq<LocatedBatch<B>>>,
    is_finished: bool,
    row: RequestedRow,
)
    requires
        ask_for_all(asked, table, columns, table.len() as int),
        plan == (RequestPlan {
            table,
            initial_requests: view_requests(asked, table),
            can_follow: |request: Request| false,
        }),
        are_handed_out(plan, requests),
        received.len() == requests.len(),
        rows_are_at_their_reader(requests, received, is_finished),
    ensures
        ({
            let lists = Seq::new(received.len(), |w: int| rows_of_batches(received[w]));
            let count = lists.flatten_alt().to_multiset().count(row);
            let is_expected = 0 <= row.request.row_group < table.len() && row.request
                == request_for(table, columns, row.request.row_group) && is_from_table(row);
            &&& count <= if is_expected { 1nat } else { 0 }
            &&& is_finished && is_expected ==> count == 1
        }),
{
    let lists = Seq::new(received.len(), |w: int| rows_of_batches(received[w]));
    let first = plan.initial_requests;
    let request = row.request;
    let reads = |w: int| 0 <= w < requests.len() && requests[w].contains(request);
    assert forall|w: int| 0 <= w < received.len() && !reads(w) implies !(
    #[trigger] lists[w]).contains(row) by {
        assert(are_located_for(received[w], w));
        assert(arrive_once(rows_of_batches(received[w]).to_multiset(), requests[w], is_finished));
        assert(rows_of_batches(received[w]).to_multiset().count(row) == 0);
    }
    let is_expected = 0 <= request.row_group < table.len() && request == request_for(
        table,
        columns,
        request.row_group,
    ) && is_from_table(row);
    if first.contains(request) {
        let i = first.index_of(request);
        assert(asked[i].view_in(table) == request);
        let w = choose|w: int| 0 <= w < requests.len() && #[trigger] requests[w].contains(request);
        assert(reads(w));
        item_is_only_in_its_list(lists, w, row);
        assert(are_located_for(received[w], w));
        assert(arrive_once(rows_of_batches(received[w]).to_multiset(), requests[w], is_finished));
    } else {
        assert forall|w: int| 0 <= w < requests.len() implies !#[trigger] reads(w) by {
            if requests[w].contains(request) {
                let k = requests[w].index_of(request);
                assert(requests[w][k] == request);
            }
        }
        item_is_only_in_its_list(lists, -1, row);
        if is_expected {
            assert(table[request.row_group].len() > 0);
            let i = choose|i: int|
                0 <= i < asked.len() && (#[trigger] asked[i]).row_group == request.row_group;
            assert(first[i] == request);
        }
    }
}

/// Every row that a scan can return is one of the table.
pub proof fn scanned_rows_are_from_the_table(
    table: Seq<Seq<Row>>,
    columns: Seq<usize>,
    row: Row,
)
    requires
        rows_with_columns(table, columns).count(row) > 0,
    ensures
        exists|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() && row == pick_columns(
                #[trigger] table[row_group][i],
                columns,
            ),
{
    let rows_of = |rows: Seq<Row>| pick_from_each(rows, columns).to_multiset();
    let row_group = crate::facts::row_bags::find_item_with_row(table, rows_of, row);
    let picked = pick_from_each(table[row_group], columns);
    assert(picked.contains(row));
    assert(row == pick_columns(table[row_group][picked.index_of(row)], columns));
}

/// What a scan of `columns` returns is the table with only these columns.
pub proof fn a_scan_is_a_projection(table: Seq<Seq<Row>>, columns: Seq<usize>)
    ensures
        rows_with_columns(table, columns) == project(table_rows(table), read_columns(columns)),
    decreases table.len(),
{
    let expressions = read_columns(columns);
    if table.len() == 0 {
        assert(project(Multiset::empty(), expressions) == Multiset::<Row>::empty());
    } else {
        let earlier = table.drop_last();
        let last = table.last();
        a_scan_is_a_projection(earlier, columns);
        project_both(table_rows(earlier), last.to_multiset(), expressions);
        project_each(last, expressions);
        assert forall|row: Row| #[trigger] evaluate_each(expressions, row) == pick_columns(
            row,
            columns,
        ) by {
            assert(evaluate_each(expressions, row) =~= pick_columns(row, columns));
        }
        assert(last.map_values(|row: Row| evaluate_each(expressions, row)) =~= pick_from_each(
            last,
            columns,
        ));
    }
}

/// Reads `columns` of all rows of `table`.
pub fn scan_table<T: Table>(table: &T, columns: Vec<usize>) -> (rows: Chain<LocatedBatch<T::Batch>>)
    requires
        columns.len() > 0,
        forall|row_group: int, row: int|
            0 <= row_group < table.row_groups().len() && 0 <= row
                < table.row_groups()[row_group].len() ==> has_columns(
                #[trigger] table.row_groups()[row_group][row],
                columns@,
            ),
    ensures
        rows.worker_count() == table.worker_count(),
        forall|sent: Seq<Seq<LocatedBatch<T::Batch>>>, is_finished: bool|
            sent.len() == rows.worker_count() && #[trigger] rows.can_send(sent, is_finished) ==> {
                let all = rows_of_items(sent.flatten_alt(), rows_in::<T::Batch>());
                &&& all.subset_of(rows_with_columns(table.row_groups(), columns@))
                &&& is_finished ==> all == rows_with_columns(table.row_groups(), columns@)
            },
{
    let ghost row_groups = table.row_groups();
    let asked = request_all(table, &columns);
    let ghost asked_for = asked@;
    proof {
        requests_can_be_read(asked@, row_groups, columns@);
    }
    let ghost can_follow = |request: Request| false;
    let (injector, senders) = table.create_injector(asked, Ghost(can_follow));
    let ghost requests = injector.requests();
    let ghost plan = RequestPlan {
        table: row_groups,
        initial_requests: view_requests(asked_for, row_groups),
        can_follow,
    };
    for sender in senders {
        let mut sender = sender;
        sender.close();
    }
    proof {
        assert forall|w: int, i: int|
            0 <= w < requests.len() && 0 <= i < requests[w].len() implies can_be_read(
            #[trigger] requests[w][i],
        ) by {}
    }
    let rows = turn_pages_into_rows(
        table.read_pages(injector),
        table.create_range_cutters(),
        table.create_decoders(),
        Ghost(requests),
    );
    proof {
        assert forall|sent: Seq<Seq<LocatedBatch<T::Batch>>>, is_finished: bool|
            sent.len() == rows.worker_count() && #[trigger] rows.can_send(
                sent,
                is_finished,
            ) implies {
            let all = rows_of_items(sent.flatten_alt(), rows_in::<T::Batch>());
            &&& all.subset_of(rows_with_columns(row_groups, columns@))
            &&& is_finished ==> all == rows_with_columns(row_groups, columns@)
        } by {
            let returned = return_batches(sent);
            batches_can_return(sent, is_finished);
            all_rows_arrive(
                asked_for,
                row_groups,
                columns@,
                plan,
                requests,
                returned,
                is_finished,
            );
            let all = sent.flatten_alt();
            batches_can_return(sent, true);
            assert forall|i: int| 0 <= i < all.len() implies 0 <= (#[trigger] all[i]).worker()
                < sent.len() by {
                each_item_is_in_a_list(sent, i);
            }
            all_items_arrive(sent, returned);
            fewer_items_have_fewer_rows(all, returned.flatten_alt(), rows_in::<T::Batch>());
            fewer_items_have_fewer_rows(returned.flatten_alt(), all, rows_in::<T::Batch>());
        }
    }
    rows
}

} // verus!
