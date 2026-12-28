//! What comes back for requests of whole row groups are the rows of the table.

#[cfg(verus_only)]
use crate::examples::scan_table::{pick_from_each, rows_with_columns};
#[cfg(verus_only)]
use crate::facts::arrivals::{a_list_is_part_of_all, each_item_is_in_a_list};
#[cfg(verus_only)]
use crate::facts::row_bags::{
    fewer_items_have_fewer_rows, rows_of_items, rows_of_lists, same_rows_of_each,
};
#[cfg(verus_only)]
use crate::facts::whole_columns::{projection_reads_whole_columns, whole_columns_are_picked};
#[cfg(verus_only)]
use crate::scan::parquet_table::{
    Table, can_be_projected, has_readable_columns, projected_columns, rows_have_their_types,
};
#[cfg(verus_only)]
use crate::scan::request_injector::{RequestPlan, are_handed_out};
#[cfg(verus_only)]
use crate::scan::table_reads::{
    ReadRequest, Request, RequestedRow, arrive_once, is_from_table, number_rows, requests_of,
};
#[cfg(verus_only)]
use crate::sql::operator::read_columns;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
use dispatch::Projection;
use parquet_engine::{ParquetTable, QueryRowGroupMetadata, RowSelection};
use std::sync::Arc;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Asks for `columns` of all rows of a row group.
pub open spec fn request_row_group(
    table: ParquetTable,
    row_group: int,
    columns: Seq<usize>,
) -> Request {
    Request {
        table,
        row_group,
        columns: read_columns(columns),
        positions: Seq::new(
            table.rows_by_row_group()[row_group].len(),
            |position: int| position,
        ),
    }
}

/// Whether `requests` ask for `columns` of each of the first `count` row groups that has rows.
pub open spec fn ask_for_row_groups(
    requests: Seq<Request>,
    table: ParquetTable,
    columns: Seq<usize>,
    count: int,
) -> bool {
    &&& forall|i: int|
        0 <= i < requests.len() ==> {
            let row_group = (#[trigger] requests[i]).row_group;
            &&& 0 <= row_group < count
            &&& table.rows_by_row_group()[row_group].len() > 0
            &&& requests[i] == request_row_group(table, row_group, columns)
        }
    &&& forall|i: int, j: int|
        0 <= i < j < requests.len() ==> (#[trigger] requests[i]).row_group < (
        #[trigger] requests[j]).row_group
    &&& forall|row_group: int|
        0 <= row_group < count && table.rows_by_row_group()[row_group].len() > 0
            ==> requests.contains(#[trigger] request_row_group(table, row_group, columns))
}

/// Asks for `columns` of every row group that has rows.
pub fn request_row_groups(
    table: &ParquetTable,
    columns: Vec<usize>,
) -> (requests: Vec<QueryRowGroupMetadata>)
    requires
        has_readable_columns(table.column_types(), columns@),
    ensures
        ask_for_row_groups(
            requests_of(requests@),
            *table,
            columns@,
            table.rows_by_row_group().len() as int,
        ),
{
    let ghost wanted = columns@;
    let projection = Arc::new(Projection { column_indices: columns, extracts: Vec::new() });
    proof {
        projection_reads_whole_columns(&*projection);
    }
    let mut requests: Vec<QueryRowGroupMetadata> = Vec::new();
    let row_group_count = table.row_groups().len();
    for row_group in 0..row_group_count
        invariant
            row_group_count == table.rows_by_row_group().len(),
            projected_columns(*projection) == read_columns(wanted),
            can_be_projected(*table, *projection),
            ask_for_row_groups(requests_of(requests@), *table, wanted, row_group as int),
    {
        let request = QueryRowGroupMetadata::new(
            table,
            row_group,
            RowSelection::All,
            projection.clone(),
        );
        let ghost earlier = requests_of(requests@);
        let ghost asked = request_row_group(*table, row_group as int, wanted);
        proof {
            assert(request.request().positions =~= asked.positions);
        }
        if request.num_rows() > 0 {
            requests.push(request);
            proof {
                let after = requests_of(requests@);
                assert(after =~= earlier.push(asked));
                assert forall|other: int|
                    0 <= other < row_group + 1 && table.rows_by_row_group()[other].len()
                        > 0 implies after.contains(
                    #[trigger] request_row_group(*table, other, wanted),
                ) by {
                    if other == row_group {
                        assert(after[earlier.len() as int] == asked);
                    } else {
                        let i = earlier.index_of(request_row_group(*table, other, wanted));
                        assert(after[i] == earlier[i]);
                    }
                }
            }
        }
    }
    requests
}

/// Lists of rows for different requests can be put together.
proof fn lists_arrive_once(
    lists: Seq<Seq<RequestedRow>>,
    requests: Seq<Seq<Request>>,
    is_finished: bool,
)
    requires
        lists.len() == requests.len(),
        forall|l: int|
            0 <= l < lists.len() ==> arrive_once(
                (#[trigger] lists[l]).to_multiset(),
                requests[l],
                is_finished,
            ),
        forall|k: int, l: int, request: Request|
            0 <= k < l < lists.len() ==> !(#[trigger] requests[k].contains(request)
                && #[trigger] requests[l].contains(request)),
    ensures
        arrive_once(lists.flatten_alt().to_multiset(), requests.flatten_alt(), is_finished),
    decreases lists.len(),
{
    if lists.len() > 0 {
        let end = lists.len() - 1;
        let earlier = lists.drop_last().flatten_alt();
        let earlier_requests = requests.drop_last().flatten_alt();
        let last_requests = requests[end];
        lists_arrive_once(lists.drop_last(), requests.drop_last(), is_finished);
        vstd::seq_lib::lemma_multiset_commutative(earlier, lists[end]);
        let all = requests.flatten_alt();
        assert(all == earlier_requests + last_requests);
        assert forall|request: Request| #[trigger] all.contains(request) <==> (
        earlier_requests.contains(request) || last_requests.contains(request)) by {
            if earlier_requests.contains(request) {
                assert(all[earlier_requests.index_of(request)] == request);
            }
            if last_requests.contains(request) {
                let i = last_requests.index_of(request);
                assert(all[earlier_requests.len() + i] == request);
            }
        }
        assert forall|request: Request| #[trigger] earlier_requests.contains(
            request,
        ) implies !last_requests.contains(request) by {
            each_item_is_in_a_list(requests.drop_last(), earlier_requests.index_of(request));
            let (k, i) = choose|k: int, i: int|
                0 <= k < end && 0 <= i < requests.drop_last()[k].len()
                    && #[trigger] requests.drop_last()[k][i] == request;
            assert(requests[k][i] == request);
            assert(requests[k].contains(request));
        }
        assert(lists.flatten_alt().to_multiset() == earlier.to_multiset().add(
            lists[end].to_multiset(),
        ));
    }
}

/// Only the values of a row that came back.
pub open spec fn row_of() -> spec_fn(RequestedRow) -> Rows {
    |requested: RequestedRow| Multiset::singleton(requested.row)
}

pub proof fn numbered_rows_are_the_rows(request: Request, first_row: int, rows: Seq<Row>)
    ensures
        rows_of_items(number_rows(request, first_row, rows), row_of()) == rows.to_multiset(),
    decreases rows.len(),
{
    let numbered = number_rows(request, first_row, rows);
    if rows.len() > 0 {
        let earlier = rows.drop_last();
        numbered_rows_are_the_rows(request, first_row, earlier);
        assert(numbered.drop_last() =~= number_rows(request, first_row, earlier));
        assert(rows =~= earlier.push(rows.last()));
        assert(rows_of_items(numbered, row_of()) =~= rows.to_multiset());
    } else {
        assert(rows_of_items(numbered, row_of()) =~= rows.to_multiset());
    }
}

/// The rows of a row group as what comes back for a request of all of them.
spec fn number_row_group(
    table: ParquetTable,
    row_group: int,
    columns: Seq<usize>,
) -> Seq<RequestedRow> {
    number_rows(
        request_row_group(table, row_group, columns),
        0,
        pick_from_each(table.rows_by_row_group()[row_group], columns),
    )
}

proof fn a_row_group_arrives_once(table: ParquetTable, row_group: int, columns: Seq<usize>)
    requires
        0 <= row_group < table.rows_by_row_group().len(),
        has_readable_columns(table.column_types(), columns),
    ensures
        arrive_once(
            number_row_group(table, row_group, columns).to_multiset(),
            seq![request_row_group(table, row_group, columns)],
            true,
        ),
{
    let request = request_row_group(table, row_group, columns);
    let numbered = number_row_group(table, row_group, columns);
    let rows = table.rows_by_row_group()[row_group];
    rows_have_their_types(&table);
    assert forall|i: int| 0 <= i < rows.len() implies is_from_table(#[trigger] numbered[i]) by {
        whole_columns_are_picked(columns, rows[i]);
    }
    assert(numbered.no_duplicates());
    numbered.lemma_multiset_has_no_duplicates();
    assert forall|row: RequestedRow| #[trigger]
        numbered.to_multiset().count(row) == if row.request == request && is_from_table(row) {
            1nat
        } else {
            0
        } by {
        if row.request == request && is_from_table(row) {
            whole_columns_are_picked(columns, rows[row.index]);
            assert(numbered[row.index] =~= row);
            assert(numbered.contains(row));
        } else if numbered.contains(row) {
            assert(is_from_table(numbered[numbered.index_of(row)]));
        }
    }
    assert(seq![request][0] == request);
}

/// The rows that the workers received are rows of the table, and all of them in the end.
pub proof fn received_rows_are_table_rows(
    table: ParquetTable,
    columns: Seq<usize>,
    plan: RequestPlan,
    requests: Seq<Seq<Request>>,
    received: Seq<Seq<RequestedRow>>,
    is_finished: bool,
)
    requires
        has_readable_columns(table.column_types(), columns),
        ask_for_row_groups(
            plan.initial_requests,
            table,
            columns,
            table.rows_by_row_group().len() as int,
        ),
        forall|request: Request| !#[trigger] (plan.can_follow)(request),
        are_handed_out(plan, requests),
        received.len() == requests.len(),
        forall|w: int|
            0 <= w < received.len() ==> arrive_once(
                (#[trigger] received[w]).to_multiset(),
                requests[w],
                is_finished,
            ),
    ensures
        ({
            let rows = rows_of_items(received.flatten_alt(), row_of());
            let all = rows_with_columns(table.rows_by_row_group(), columns);
            &&& rows.subset_of(all)
            &&& is_finished ==> rows == all
        }),
{
    let row_groups = table.rows_by_row_group();
    let arrived = received.flatten_alt();
    let arrived_requests = requests.flatten_alt();
    assert forall|v: int, w: int, request: Request| 0 <= v < w < requests.len() implies !(
    #[trigger] requests[v].contains(request) && #[trigger] requests[w].contains(request)) by {
        if requests[v].contains(request) {
            assert(plan.initial_requests.contains(requests[v][requests[v].index_of(request)]));
        }
    }
    lists_arrive_once(received, requests, is_finished);

    let numbered = Seq::new(row_groups.len(), |i: int| number_row_group(table, i, columns));
    let asked = Seq::new(row_groups.len(), |i: int| seq![request_row_group(table, i, columns)]);
    let table_requests = asked.flatten_alt();
    let table_rows = numbered.flatten_alt();
    assert forall|i: int| 0 <= i < numbered.len() implies arrive_once(
        (#[trigger] numbered[i]).to_multiset(),
        asked[i],
        true,
    ) by {
        a_row_group_arrives_once(table, i, columns);
    }
    lists_arrive_once(numbered, asked, true);

    assert forall|request: Request| #[trigger] arrived_requests.contains(
        request,
    ) implies table_requests.contains(request) by {
        each_item_is_in_a_list(requests, arrived_requests.index_of(request));
        let (w, i) = choose|w: int, i: int|
            0 <= w < requests.len() && 0 <= i < requests[w].len() && #[trigger] requests[w][i]
                == request;
        assert(plan.initial_requests.contains(requests[w][i]));
        let k = plan.initial_requests.index_of(request);
        let row_group = plan.initial_requests[k].row_group;
        a_list_is_part_of_all(asked, row_group, 0);
        assert(asked[row_group][0] == request);
    }
    assert forall|row: RequestedRow| #[trigger]
        arrived.to_multiset().count(row) <= table_rows.to_multiset().count(row) by {}
    fewer_items_have_fewer_rows(arrived, table_rows, row_of());
    if is_finished {
        assert forall|row: RequestedRow| #[trigger]
            table_rows.to_multiset().count(row) <= arrived.to_multiset().count(row) by {
            if table_rows.to_multiset().count(row) > 0 {
                let request = row.request;
                assert(table_requests.contains(request) && is_from_table(row));
                each_item_is_in_a_list(asked, table_requests.index_of(request));
                let (row_group, i) = choose|row_group: int, i: int|
                    0 <= row_group < asked.len() && 0 <= i < asked[row_group].len()
                        && #[trigger] asked[row_group][i] == request;
                assert(request == request_row_group(table, row_group, columns));
                assert(plan.initial_requests.contains(request));
                let w = choose|w: int|
                    0 <= w < requests.len() && #[trigger] requests[w].contains(request);
                a_list_is_part_of_all(requests, w, requests[w].index_of(request));
                assert(arrived_requests.contains(request));
            }
        }
        fewer_items_have_fewer_rows(table_rows, arrived, row_of());
    }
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
    if is_finished {
        assert(rows_of_items(arrived, row_of()) =~= rows_with_columns(row_groups, columns));
    }
}

} // verus!
