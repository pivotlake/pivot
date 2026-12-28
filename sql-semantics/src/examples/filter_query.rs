//! The whole query around `FilterColumnsFirst`: `SELECT * FROM table WHERE
//! column = constant`, as a chain of operators.

#[cfg(verus_only)]
use super::carry_info::WithInfo;
use super::filter_columns_first::ReadFor;
#[cfg(verus_only)]
use super::filter_columns_first::{
    FilterColumnsFirst, FilterColumnsFirstDefinition, can_start, first_columns, is_initial_request,
    is_second_request, owed, requested_rows,
};
use super::integer_equals::IntegerEquals;
#[cfg(verus_only)]
use super::locate_rows::{
    LocatedBatch, are_located_for, rows_of_batches, rows_of_two_located_lists,
};
use super::pending_reads::TableReads;
#[cfg(verus_only)]
use super::query_definition::{QueryDefinition, accepts_table};
#[cfg(verus_only)]
use super::return_rows::rows_are_at_their_reader;
use super::return_rows::turn_pages_into_rows;
use crate::examples::filter_columns_first::FilterColumnsFirstFactory;
#[cfg(verus_only)]
use crate::examples::filter_columns_first::filter_columns_first_is_proved;
#[cfg(verus_only)]
use crate::facts::arrivals::each_item_is_in_a_list;
#[cfg(verus_only)]
use crate::facts::row_bags::{add_all, put_one_in, restrict_bags, split_in_two};
#[cfg(verus_only)]
use crate::facts::whole_columns::projection_reads_whole_columns;
#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, has_columns};
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{
    Chain, definitions_of, operator_can_send, operators_can_send, worker_count,
};
#[cfg(verus_only)]
use crate::pipeline::channels::{Channels, arrives_at_its_worker};
#[cfg(verus_only)]
use crate::pipeline::operator::{
    OperatorDefinition, Taken, all_rows, builds, items_sent, items_taken,
};
#[cfg(verus_only)]
use crate::query::{rows_of_workers, table_rows};
#[cfg(verus_only)]
use crate::scan::parquet_table::{Table, can_be_projected, projected_columns};
#[cfg(verus_only)]
use crate::scan::predicate::conditions_of;
use crate::scan::request_injector::RequestInjector;
#[cfg(verus_only)]
use crate::scan::request_injector::{RequestPlan, are_handed_out};
#[cfg(verus_only)]
use crate::scan::table_reads::{
    ReadRequest, Request, RequestedRow, arrive_once, can_be_read, is_from_table, requests_of,
};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, Projection, return_to_worker_mpsc};
use parquet_engine::{ParquetTable, QueryRowGroupMetadata, RowSelection};
use std::sync::Arc;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::map::group_map_lemmas,
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    vstd::set::group_set_lemmas,
};

/// The part of the initial requests that `worker` reads.
spec fn requests_of_worker(
    all: TableReads<ReadFor>,
    worker_of: spec_fn(ReadFor) -> int,
    worker: int,
) -> TableReads<ReadFor> {
    TableReads {
        pending: all.pending.restrict(
            all.pending.dom().filter(|info: ReadFor| worker_of(info) == worker),
        ),
        ..all
    }
}

/// The bags of the requests handed to the first `worker_count` workers.
spec fn bags_of_first_workers(
    bags: Map<ReadFor, Rows>,
    worker_of: spec_fn(ReadFor) -> int,
    worker_count: int,
) -> Map<ReadFor, Rows> {
    restrict_bags(bags, |info: ReadFor| worker_of(info) < worker_count)
}

/// What the workers send is what is owed for the requests handed to them.
proof fn workers_send_what_is_owed(
    query: IntegerEquals,
    all: TableReads<ReadFor>,
    worker_of: spec_fn(ReadFor) -> int,
    sent: Seq<Seq<RecordBatch>>,
)
    requires
        forall|info: ReadFor| #[trigger]
            all.pending.contains_key(info) ==> 0 <= worker_of(info),
        forall|worker: int|
            0 <= worker < sent.len() ==> all_rows(#[trigger] sent[worker]).to_multiset()
                == add_all(owed(query, requests_of_worker(all, worker_of, worker))),
    ensures
        rows_of_workers(sent) == add_all(
            bags_of_first_workers(owed(query, all), worker_of, sent.len() as int),
        ),
    decreases sent.len(),
{
    let bags = owed(query, all);
    let up_to_last = bags_of_first_workers(bags, worker_of, sent.len() as int);
    if sent.len() == 0 {
        assert(up_to_last.dom() =~= Set::empty());
    } else {
        let last = sent.len() - 1;
        let earlier = sent.drop_last();
        assert forall|worker: int| 0 <= worker < earlier.len() implies all_rows(
            #[trigger] earlier[worker],
        ).to_multiset() == add_all(owed(query, requests_of_worker(all, worker_of, worker))) by {
            assert(earlier[worker] == sent[worker]);
        }
        workers_send_what_is_owed(query, all, worker_of, earlier);
        let is_earlier = |info: ReadFor| worker_of(info) < last;
        split_in_two(up_to_last, is_earlier);
        assert(restrict_bags(up_to_last, is_earlier) =~= bags_of_first_workers(
            bags,
            worker_of,
            last,
        ));
        assert(restrict_bags(up_to_last, |info: ReadFor| !is_earlier(info)) =~= owed(
            query,
            requests_of_worker(all, worker_of, last),
        ));
        assert(sent.last() == sent[last]);
    }
}

/// What is owed once the filtered column of the first row groups was requested.
spec fn covers_row_groups(
    query: IntegerEquals,
    reads: TableReads<ReadFor>,
    row_group_count: int,
) -> bool {
    &&& forall|info: ReadFor| #[trigger]
        reads.pending.contains_key(info) ==> {
            &&& is_initial_request(query, reads.rows(), info, reads.pending[info])
            &&& reads.pending[info].row_group < row_group_count
        }
    &&& add_all(owed(query, reads)) == query.expected_output(
        table_rows(reads.rows().take(row_group_count)),
    )
}

/// The filtered column of one more row group is requested, or it has no rows.
proof fn covers_one_more(
    query: IntegerEquals,
    reads: TableReads<ReadFor>,
    row_group: usize,
    request: Option<WithInfo<ReadFor, QueryRowGroupMetadata>>,
)
    requires
        accepts_table(query, reads.rows()),
        query.accepts_types(reads.table.column_types()),
        row_group < reads.rows().len(),
        reads.rows()[row_group as int].len() <= u32::MAX,
        covers_row_groups(query, reads, row_group as int),
        match request {
            Some(request) => {
                &&& reads.rows()[row_group as int].len() > 0
                &&& request.item.request().table == reads.table
                &&& request.info == (ReadFor::FilteredColumn { row_group })
                &&& request.item.request().row_group == row_group
                &&& request.item.request().columns == first_columns(query)
                &&& request.item.request().positions == Seq::new(
                    reads.rows()[row_group as int].len(),
                    |position: int| position,
                )
            },
            None => reads.rows()[row_group as int].len() == 0,
        },
    ensures
        match request {
            Some(request) => {
                &&& reads.can_read(request)
                &&& covers_row_groups(
                    query,
                    reads.after_read_requested(request),
                    row_group + 1,
                )
            },
            None => covers_row_groups(query, reads, row_group + 1),
        },
{
    let rows = reads.rows()[row_group as int];
    let earlier = table_rows(reads.rows().take(row_group as int));
    assert(reads.rows().take(row_group + 1).drop_last() =~= reads.rows().take(row_group as int));
    assert(table_rows(reads.rows().take(row_group + 1)) == earlier.add(rows.to_multiset()));
    assert(query.expected_output(earlier.add(rows.to_multiset())) =~= query.expected_output(
        earlier,
    ).add(query.expected_output(rows.to_multiset())));
    if let Some(request) = request {
        let after = reads.after_read_requested(request);
        let info = request.info;
        assert(requested_rows(after.rows(), after.pending[info]) =~= rows);
        let bag = query.expected_output(rows.to_multiset());
        assert(!reads.pending.contains_key(info));
        assert(owed(query, after) =~= owed(query, reads).insert(info, bag));
        put_one_in(owed(query, reads), info, bag);
        assert(add_all(owed(query, after)) =~= query.expected_output(earlier).add(bag));
    } else {
        assert(rows.to_multiset() =~= Multiset::empty());
        assert(earlier.add(rows.to_multiset()) =~= earlier);
    }
}

/// Whether `requests` ask for the filtered column of the first `row_group_count` row
/// groups, and are what is pending in `all`.
spec fn are_initial_requests(
    query: IntegerEquals,
    all: TableReads<ReadFor>,
    requests: Seq<QueryRowGroupMetadata>,
    row_group_count: int,
) -> bool {
    &&& accepts_table(query, all.rows())
    &&& covers_row_groups(query, all, row_group_count)
    &&& forall|i: int|
        0 <= i < requests.len() ==> {
            let request = #[trigger] requests[i];
            let info = ReadFor::FilteredColumn { row_group: request.request().row_group as usize };
            &&& request.request().row_group < row_group_count
            &&& can_be_read(request.request())
            &&& all.pending.contains_key(info)
            &&& all.request(info) == request.request()
        }
    &&& forall|i: int, j: int|
        0 <= i < j < requests.len() ==> (#[trigger] requests[i]).request().row_group < (
        #[trigger] requests[j]).request().row_group
    &&& forall|info: ReadFor| #[trigger]
        all.pending.contains_key(info) ==> exists|i: int|
            0 <= i < requests.len() && info == (ReadFor::FilteredColumn {
                row_group: (#[trigger] requests[i]).request().row_group as usize,
            })
}

/// Requests the filtered column of every row group that has rows.
fn list_initial_requests(query: &IntegerEquals, table: &ParquetTable) -> (listed: (
    Vec<QueryRowGroupMetadata>,
    Ghost<TableReads<ReadFor>>,
))
    requires
        accepts_table(*query, table.rows_by_row_group()),
        query.accepts_types(table.column_types()),
    ensures
        listed.1@.table == *table,
        are_initial_requests(
            *query,
            listed.1@,
            listed.0@,
            table.rows_by_row_group().len() as int,
        ),
{
    let mut requests: Vec<QueryRowGroupMetadata> = Vec::new();
    let ghost mut all = TableReads::<ReadFor>::none(*table);
    let row_group_count = table.row_groups().len();
    let columns = Arc::new(Projection { column_indices: vec![query.column], extracts: Vec::new() });
    proof {
        assert(columns.column_indices@ =~= seq![query.column]);
        projection_reads_whole_columns(&*columns);
    }
    let mut row_group: usize = 0;
    proof {
        assert(owed(*query, all).dom() =~= Set::empty());
        assert(all.rows().take(0) =~= Seq::empty());
        assert(query.expected_output(Multiset::empty()) =~= Multiset::empty());
    }
    while row_group < row_group_count
        invariant
            row_group <= row_group_count == table.rows_by_row_group().len(),
            all.table == *table,
            query.accepts_types(table.column_types()),
            projected_columns(*columns) == first_columns(*query),
            can_be_projected(*table, *columns),
            are_initial_requests(*query, all, requests@, row_group as int),
        decreases row_group_count - row_group,
    {
        let request = QueryRowGroupMetadata::new(
            table,
            row_group,
            RowSelection::All,
            columns.clone(),
        );
        if request.num_rows() > 0 {
            let ghost before = all;
            let ghost earlier = requests@;
            let ghost info = ReadFor::FilteredColumn { row_group };
            proof {
                let request = WithInfo { info, item: request };
                covers_one_more(*query, all, row_group, Some(request));
                all = all.after_read_requested(request);
            }
            requests.push(request);
            proof {
                assert(all.request(info) == request.request());
                assert forall|i: int| 0 <= i < requests.len() implies {
                    let request = #[trigger] requests[i];
                    let info = ReadFor::FilteredColumn { row_group: request.request().row_group as usize };
                    &&& request.request().row_group < row_group + 1
                    &&& can_be_read(request.request())
                    &&& all.pending.contains_key(info)
                    &&& all.request(info) == request.request()
                } by {
                    if i < earlier.len() {
                        assert(requests[i] == earlier[i]);
                    }
                }
                assert forall|other: ReadFor| #[trigger] all.pending.contains_key(other) implies exists|
                    i: int,
                |
                    0 <= i < requests.len() && other == (ReadFor::FilteredColumn {
                        row_group: (#[trigger] requests[i]).request().row_group as usize,
                    }) by {
                    if other == info {
                        assert(requests[earlier.len() as int].request().row_group == row_group);
                    } else {
                        assert(before.pending.contains_key(other));
                        let i = choose|i: int|
                            0 <= i < earlier.len() && other == (ReadFor::FilteredColumn {
                                row_group: (#[trigger] earlier[i]).request().row_group as usize,
                            });
                        assert(requests[i] == earlier[i]);
                    }
                }
            }
        } else {
            proof {
                covers_one_more(*query, all, row_group, None);
            }
        }
        row_group += 1;
    }
    (requests, Ghost(all))
}

proof fn initial_requests_can_be_sent(
    query: IntegerEquals,
    all: TableReads<ReadFor>,
    requests: Seq<QueryRowGroupMetadata>,
    row_group_count: int,
)
    requires
        are_initial_requests(query, all, requests, row_group_count),
    ensures
        forall|i: int|
            0 <= i < requests.len() ==> can_be_read(
                #[trigger] requests_of(requests)[i],
            ),
        requests_of(requests).no_duplicates(),
{
    let viewed = requests_of(requests);
    assert forall|i: int| 0 <= i < requests.len() implies can_be_read(#[trigger] viewed[i]) by {
        assert(can_be_read(requests[i].request()));
    }
    assert forall|i: int, j: int|
        0 <= i < viewed.len() && 0 <= j < viewed.len() && i != j implies viewed[i]
        != viewed[j] by {
        assert(viewed[i].row_group == requests[i].request().row_group);
        assert(viewed[j].row_group == requests[j].request().row_group);
    }
}

/// The worker that reads the request `info` is for.
spec fn find_worker(all: TableReads<ReadFor>, requests: Seq<Seq<Request>>) -> spec_fn(
    ReadFor,
) -> int {
    |info: ReadFor|
        choose|w: int|
            0 <= w < requests.len() && #[trigger] requests[w].contains(all.request(info))
}

/// What the operator of worker `w` does.
spec fn define_operator(
    query: IntegerEquals,
    all: TableReads<ReadFor>,
    requests: Seq<Seq<Request>>,
    w: int,
) -> FilterColumnsFirstDefinition {
    FilterColumnsFirstDefinition {
        query,
        start: requests_of_worker(all, find_worker(all, requests), w),
        requests: requests[w],
    }
}

/// What the operator of each worker has to send.
spec fn define_operators(
    query: IntegerEquals,
    all: TableReads<ReadFor>,
    requests: Seq<Seq<Request>>,
) -> Seq<OperatorDefinition<LocatedBatch, RecordBatch>> {
    Seq::new(
        requests.len(),
        |w: int| define_operator(query, all, requests, w).definition(),
    )
}

/// However the initial requests are handed out, each worker can start.
proof fn every_worker_can_start(
    query: IntegerEquals,
    all: TableReads<ReadFor>,
    initial_requests: Seq<QueryRowGroupMetadata>,
    row_group_count: int,
    plan: RequestPlan,
    requests: Seq<Seq<Request>>,
    w: int,
)
    requires
        query.accepts_types(all.table.column_types()),
        are_initial_requests(query, all, initial_requests, row_group_count),
        plan == (RequestPlan {
            table: all.table,
            initial_requests: requests_of(initial_requests),
            can_follow: |request: Request| is_second_request(query, request),
        }),
        initial_requests.len() <= usize::MAX,
        are_handed_out(plan, requests),
        0 <= w < requests.len(),
    ensures
        can_start(define_operator(query, all, requests, w), plan),
{
    let worker_of = find_worker(all, requests);
    let definition = define_operator(query, all, requests, w);
    let start = definition.start;
    let first = plan.initial_requests;
    pending_requests_have_a_worker(query, all, initial_requests, row_group_count, plan, requests);
    assert forall|request: Request| #[trigger] first.contains(request) implies request.columns
        == first_columns(query) by {
        let i = first.index_of(request);
        let info = ReadFor::FilteredColumn { row_group: initial_requests[i].request().row_group as usize };
        assert(all.pending.contains_key(info));
        assert(is_initial_request(query, all.rows(), info, all.pending[info]));
    }
    assert forall|info: ReadFor| #[trigger] start.pending.contains_key(info) implies {
        &&& is_initial_request(query, start.rows(), info, start.pending[info])
        &&& plan.initial_requests.contains(start.request(info))
        &&& requests[w].contains(start.request(info))
    } by {
        assert(all.pending.contains_key(info));
        assert(worker_of(info) == w);
        assert(start.request(info) == all.request(info));
    }
    assert forall|request: Request| #[trigger] requests[w].contains(request) implies {
        &&& can_be_read(request)
        &&& request.table == start.table
        &&& is_second_request(query, request) || exists|info: ReadFor| #[trigger]
            start.pending.contains_key(info) && start.request(info) == request
    } by {
        let k = requests[w].index_of(request);
        assert(requests[w][k] == request);
        if !is_second_request(query, request) {
            assert(first.contains(request));
            let i = first.index_of(request);
            assert(first[i] == initial_requests[i].request());
            let info = ReadFor::FilteredColumn { row_group: initial_requests[i].request().row_group as usize };
            assert(all.pending.contains_key(info));
            assert(all.request(info) == request);
            let v = worker_of(info);
            assert(requests[v].contains(request));
            assert(v == w);
            assert(start.pending.contains_key(info));
            assert(start.request(info) == request);
        }
    }
}

/// Each initial request is read by one of the workers.
proof fn pending_requests_have_a_worker(
    query: IntegerEquals,
    all: TableReads<ReadFor>,
    initial_requests: Seq<QueryRowGroupMetadata>,
    row_group_count: int,
    plan: RequestPlan,
    requests: Seq<Seq<Request>>,
)
    requires
        are_initial_requests(query, all, initial_requests, row_group_count),
        plan.initial_requests == requests_of(initial_requests),
        are_handed_out(plan, requests),
    ensures
        forall|info: ReadFor| #[trigger]
            all.pending.contains_key(info) ==> {
                let w = find_worker(all, requests)(info);
                &&& 0 <= w < requests.len()
                &&& requests[w].contains(all.request(info))
                &&& plan.initial_requests.contains(all.request(info))
            },
{
    assert forall|info: ReadFor| #[trigger] all.pending.contains_key(info) implies {
        let w = find_worker(all, requests)(info);
        &&& 0 <= w < requests.len()
        &&& requests[w].contains(all.request(info))
        &&& plan.initial_requests.contains(all.request(info))
    } by {
        let i = choose|i: int|
            0 <= i < initial_requests.len() && info == (ReadFor::FilteredColumn {
                row_group: (#[trigger] initial_requests[i]).request().row_group as usize,
            });
        assert(plan.initial_requests[i] == all.request(info));
        assert(plan.initial_requests.contains(all.request(info)));
    }
}

/// A batch that reached its worker is accepted, whatever came before it.
proof fn received_batches_are_accepted(
    received: Seq<LocatedBatch>,
    requests: Seq<Request>,
    i: int,
)
    requires
        arrive_once(rows_of_batches(received).to_multiset(), requests, false),
        0 <= i < received.len(),
    ensures
        arrive_once(
            rows_of_batches(received.take(i).push(received[i])).to_multiset(),
            requests,
            false,
        ),
{
    let some = received.take(i).push(received[i]);
    let others = received.skip(i + 1);
    assert(received =~= some + others);
    rows_of_two_located_lists(some, others);
    vstd::seq_lib::lemma_multiset_commutative(rows_of_batches(some), rows_of_batches(others));
    let all_rows = rows_of_batches(received).to_multiset();
    let some_rows = rows_of_batches(some).to_multiset();
    assert(all_rows == some_rows.add(rows_of_batches(others).to_multiset()));
    assert forall|row: RequestedRow| {
        let is_requested = requests.contains(row.request) && is_from_table(row);
        #[trigger] some_rows.count(row) <= if is_requested { 1nat } else { 0 }
    } by {
        assert(some_rows.count(row) <= all_rows.count(row));
    }
}

/// What all workers send is the answer.
proof fn workers_send_the_answer(
    query: IntegerEquals,
    all: TableReads<ReadFor>,
    initial_requests: Seq<QueryRowGroupMetadata>,
    plan: RequestPlan,
    requests: Seq<Seq<Request>>,
    received: Seq<Seq<LocatedBatch>>,
    sent: Seq<Seq<RecordBatch>>,
)
    requires
        are_initial_requests(query, all, initial_requests, all.rows().len() as int),
        plan.initial_requests == requests_of(initial_requests),
        are_handed_out(plan, requests),
        received.len() == requests.len(),
        rows_are_at_their_reader(requests, received, seq![], true),
        operators_can_send(define_operators(query, all, requests), received, sent, true),
    ensures
        rows_of_workers(sent) == query.expected_output(table_rows(all.rows())),
{
    let worker_of = find_worker(all, requests);
    let definitions = define_operators(query, all, requests);
    pending_requests_have_a_worker(
        query,
        all,
        initial_requests,
        all.rows().len() as int,
        plan,
        requests,
    );
    assert forall|w: int| 0 <= w < sent.len() implies all_rows(#[trigger] sent[w]).to_multiset()
        == add_all(owed(query, requests_of_worker(all, worker_of, w))) by {
        assert(operator_can_send(definitions[w], received[w], sent[w], true));
        let history = choose|history: Seq<Taken<LocatedBatch, RecordBatch>>|
            {
                &&& #[trigger] (definitions[w].allows)(history, true)
                &&& items_taken(history) == received[w]
                &&& items_sent(history) == sent[w]
            };
        assert(are_located_for(received[w], w));
        assert(arrive_once(rows_of_batches(received[w]).to_multiset(), requests[w], true));
    }
    workers_send_what_is_owed(query, all, worker_of, sent);
    assert(bags_of_first_workers(owed(query, all), worker_of, sent.len() as int) =~= owed(
        query,
        all,
    ));
    assert(all.rows().take(all.rows().len() as int) =~= all.rows());
}

/// The chain that answers `query`.
pub fn answer_query(
    dispatcher: &DataFlowDispatcher,
    query: IntegerEquals,
    table: &Arc<ParquetTable>,
) -> (answer: BoxedChain<RecordBatch>)
    requires
        accepts_table(query, table.rows_by_row_group()),
        query.accepts_types(table.column_types()),
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> rows_of_workers(sent) == query.expected_output(
                table_rows(table.rows_by_row_group()),
            ),
{
    let (initial_requests, Ghost(all)) = list_initial_requests(&query, table);
    let ghost first = initial_requests@;
    assert(first.len() == initial_requests.len());
    let ghost row_group_count = table.rows_by_row_group().len() as int;
    let ghost can_follow = |request: Request| is_second_request(query, request);
    proof {
        initial_requests_can_be_sent(query, all, first, row_group_count);
    }
    let (injector, senders) = RequestInjector::create(
        dispatcher,
        table,
        initial_requests,
        Ghost(can_follow),
    );
    let ghost requests = injector.requests();
    let ghost plan = RequestPlan {
        table: all.table,
        initial_requests: requests_of(first),
        can_follow,
    };
    let ghost definitions = define_operators(query, all, requests);
    let mut operators: Vec<FilterColumnsFirstFactory> = Vec::new();
    for sender in iter: senders
        invariant
            iter.seq() == senders@,
            operators.len() == iter.index(),
            senders.len() == requests.len(),
            definitions == define_operators(query, all, requests),
            plan == (RequestPlan {
                table: all.table,
                initial_requests: requests_of(first),
                can_follow: |request: Request| is_second_request(query, request),
            }),
            are_initial_requests(query, all, first, row_group_count),
            first.len() <= usize::MAX,
            are_handed_out(plan, requests),
            query.accepts_types(all.table.column_types()),
            all.table == **table,
            forall|w: int|
                0 <= w < senders.len() ==> {
                    let sender = #[trigger] senders[w];
                    &&& sender.plan() == plan
                    &&& sender.requests() == requests[w]
                    &&& sender.sent() == Seq::<Request>::empty()
                    &&& !sender.closed()
                },
            forall|w: int|
                0 <= w < operators.len() ==> builds(#[trigger] operators[w], definitions[w]),
    {
        let ghost w = operators.len() as int;
        proof {
            every_worker_can_start(
                query,
                all,
                first,
                row_group_count,
                plan,
                requests,
                w,
            );
            assert(senders[w] == sender);
        }
        let IntegerEquals { column, constant, column_count } = query;
        operators.push(
            FilterColumnsFirstFactory {
                query: IntegerEquals { column, constant, column_count },
                table: table.clone(),
                requests: sender,
                start: Ghost(define_operator(query, all, requests, w).start),
            },
        );
    }
    proof {
        assert forall|w: int, i: int|
            0 <= w < requests.len() && 0 <= i < requests[w].len() implies can_be_read(
            #[trigger] requests[w][i],
        ) by {}
    }
    let no_conditions = Arc::new(Vec::new());
    proof {
        assert(conditions_of(no_conditions@) =~= seq![]);
    }
    let rows = turn_pages_into_rows(
        injector.read_pages(dispatcher),
        Ghost(requests),
        no_conditions,
    );
    let channels = return_to_worker_mpsc(rows.dispatcher().worker_count());
    proof {
        assert forall|
            sent: Seq<Seq<LocatedBatch>>,
            received: Seq<Seq<LocatedBatch>>,
            w: int,
            i: int,
        |
            sent.len() == rows.worker_count() && rows.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies (definitions[w].accepts)(
                    received[w].take(i),
                    #[trigger] received[w][i],
                ) by {
            assert(arrives_at_its_worker(sent, received, false));
            assert(rows_are_at_their_reader(requests, received, seq![], false));
            assert(are_located_for(received[w], w));
            received_batches_are_accepted(received[w], requests[w], i);
            let (batch, all) = (received[w][i], sent.flatten_alt());
            assert(received[w].to_multiset().contains(batch));
            assert(all.to_multiset().contains(batch));
            each_item_is_in_a_list(sent, all.index_of(batch));
        }
    }
    proof {
        filter_columns_first_is_proved();
        assert(definitions_of(operators@) =~= definitions);
    }
    let answer = rows.chain(channels, operators).boxed();
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies rows_of_workers(sent) == query.expected_output(
            table_rows(table.rows_by_row_group()),
        ) by {
            let (batches, received) = choose|
                batches: Seq<Seq<LocatedBatch>>,
                received: Seq<Seq<LocatedBatch>>,
            |
                {
                    &&& batches.len() == rows.worker_count()
                    &&& #[trigger] rows.can_send(batches, true)
                    &&& #[trigger] channels.can_deliver(batches, received, true)
                    &&& operators_can_send(definitions, received, sent, true)
                };
            assert(arrives_at_its_worker(batches, received, true));
            workers_send_the_answer(
                query,
                all,
                first,
                plan,
                requests,
                received,
                sent,
            );
        }
    }
    answer
}

} // verus!
