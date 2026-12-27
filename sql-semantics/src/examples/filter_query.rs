//! The whole query around [`FilterColumnsFirst`]: `SELECT * FROM table WHERE
//! column = constant`, as a chain of operators.

#[cfg(verus_only)]
use super::carry_info::WithInfo;
use super::filter_columns_first::{FilterColumnsFirst, ReadFor};
#[cfg(verus_only)]
use super::filter_columns_first::{
    FilterColumnsFirstDefinition, can_start, is_initial_request, is_second_request, owed,
    requested_rows,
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
#[cfg(verus_only)]
use crate::facts::arrivals::each_item_is_in_a_list;
#[cfg(verus_only)]
use crate::facts::row_bags::{add_all, put_one_in, restrict_bags, split_in_two};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::has_columns;
use crate::pipeline::chain::{Chain, VerifiedOperatorFactory};
#[cfg(verus_only)]
use crate::pipeline::chain::{arrives_at_its_worker, operator_can_send, operators_can_send};
use crate::pipeline::column_type::ColumnType;
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{
    OperatorDefinition, Taken, VerifiedOperator, all_rows, items_sent, items_taken,
};
#[cfg(verus_only)]
use crate::query::{rows_of_workers, table_rows};
use crate::scan::request_injector::RequestSender;
#[cfg(verus_only)]
use crate::scan::request_injector::{RequestPlan, are_handed_out};
use crate::scan::scan_operators::Table;
use crate::scan::table_reads::{ReadRequest, RowSelection};
#[cfg(verus_only)]
use crate::scan::table_reads::{
    Request, RequestedRow, arrive_once, can_be_read, is_from_table, view_requests,
};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows};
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
proof fn workers_send_what_is_owed<B: Batch>(
    query: IntegerEquals,
    all: TableReads<ReadFor>,
    worker_of: spec_fn(ReadFor) -> int,
    sent: Seq<Seq<B>>,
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
            &&& is_initial_request(query, reads.table, info, reads.pending[info])
            &&& reads.pending[info].row_group < row_group_count
        }
    &&& add_all(owed(query, reads)) == query.expected_output(
        table_rows(reads.table.take(row_group_count)),
    )
}

/// The filtered column of one more row group is requested, or it has no rows.
proof fn covers_one_more(
    query: IntegerEquals,
    reads: TableReads<ReadFor>,
    row_group: usize,
    request: Option<WithInfo<ReadFor, ReadRequest>>,
)
    requires
        accepts_table(query, reads.table),
        row_group < reads.table.len(),
        reads.table[row_group as int].len() <= u32::MAX,
        covers_row_groups(query, reads, row_group as int),
        match request {
            Some(request) => {
                &&& reads.table[row_group as int].len() > 0
                &&& request.info == (ReadFor::FilteredColumn { row_group })
                &&& request.item.row_group == row_group
                &&& request.item.columns@ == seq![query.column]
                &&& request.item.selection is All
            },
            None => reads.table[row_group as int].len() == 0,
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
    let rows = reads.table[row_group as int];
    let earlier = table_rows(reads.table.take(row_group as int));
    assert(reads.table.take(row_group + 1).drop_last() =~= reads.table.take(row_group as int));
    assert(table_rows(reads.table.take(row_group + 1)) == earlier.add(rows.to_multiset()));
    assert(query.expected_output(earlier.add(rows.to_multiset())) =~= query.expected_output(
        earlier,
    ).add(query.expected_output(rows.to_multiset())));
    if let Some(request) = request {
        let after = reads.after_read_requested(request);
        let info = request.info;
        assert(requested_rows(after.table, after.pending[info]) =~= rows);
        let bag = query.expected_output(rows.to_multiset());
        assert(!reads.pending.contains_key(info));
        assert(owed(query, after) =~= owed(query, reads).insert(info, bag));
        put_one_in(owed(query, reads), info, bag);
        assert(add_all(owed(query, after)) =~= query.expected_output(earlier).add(bag));
        assert forall|row: int| 0 <= row < rows.len() implies has_columns(
            #[trigger] rows[row],
            seq![query.column],
        ) by {
            assert(query.accepts(reads.table[row_group as int][row]));
        }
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
    requests: Seq<ReadRequest>,
    row_group_count: int,
) -> bool {
    &&& accepts_table(query, all.table)
    &&& covers_row_groups(query, all, row_group_count)
    &&& forall|i: int|
        0 <= i < requests.len() ==> {
            let request = #[trigger] requests[i];
            let info = ReadFor::FilteredColumn { row_group: request.row_group };
            &&& request.row_group < row_group_count
            &&& can_be_read(request.view_in(all.table))
            &&& all.pending.contains_key(info)
            &&& all.request(info) == request.view_in(all.table)
        }
    &&& forall|i: int, j: int|
        0 <= i < j < requests.len() ==> (#[trigger] requests[i]).row_group < (
        #[trigger] requests[j]).row_group
    &&& forall|info: ReadFor| #[trigger]
        all.pending.contains_key(info) ==> exists|i: int|
            0 <= i < requests.len() && info == (ReadFor::FilteredColumn {
                row_group: (#[trigger] requests[i]).row_group,
            })
}

/// Requests the filtered column of every row group that has rows.
fn list_initial_requests<T: Table>(query: &IntegerEquals, table: &T) -> (listed: (
    Vec<ReadRequest>,
    Ghost<TableReads<ReadFor>>,
))
    requires
        accepts_table(*query, table.row_groups()),
    ensures
        listed.1@.table == table.row_groups(),
        are_initial_requests(
            *query,
            listed.1@,
            listed.0@,
            table.row_groups().len() as int,
        ),
{
    let mut requests: Vec<ReadRequest> = Vec::new();
    let ghost mut all = TableReads::<ReadFor>::none(table.row_groups());
    let row_group_count = table.count_row_groups();
    let mut row_group: usize = 0;
    proof {
        assert(owed(*query, all).dom() =~= Set::empty());
        assert(all.table.take(0) =~= Seq::empty());
        assert(query.expected_output(Multiset::empty()) =~= Multiset::empty());
    }
    while row_group < row_group_count
        invariant
            row_group <= row_group_count == table.row_groups().len(),
            all.table == table.row_groups(),
            are_initial_requests(*query, all, requests@, row_group as int),
        decreases row_group_count - row_group,
    {
        if table.count_rows(row_group) > 0 {
            let columns = vec![query.column];
            let request = ReadRequest { row_group, columns, selection: RowSelection::All };
            let ghost before = all;
            let ghost earlier = requests@;
            let ghost info = ReadFor::FilteredColumn { row_group };
            proof {
                let request = WithInfo { info, item: request };
                assert(columns@ =~= seq![query.column]);
                covers_one_more(*query, all, row_group, Some(request));
                all = all.after_read_requested(request);
            }
            requests.push(request);
            proof {
                assert(all.request(info) == request.view_in(all.table));
                assert forall|i: int| 0 <= i < requests.len() implies {
                    let request = #[trigger] requests[i];
                    let info = ReadFor::FilteredColumn { row_group: request.row_group };
                    &&& request.row_group < row_group + 1
                    &&& can_be_read(request.view_in(all.table))
                    &&& all.pending.contains_key(info)
                    &&& all.request(info) == request.view_in(all.table)
                } by {
                    if i < earlier.len() {
                        assert(requests[i] == earlier[i]);
                    }
                }
                assert forall|other: ReadFor| #[trigger] all.pending.contains_key(other) implies exists|
                    i: int,
                |
                    0 <= i < requests.len() && other == (ReadFor::FilteredColumn {
                        row_group: (#[trigger] requests[i]).row_group,
                    }) by {
                    if other == info {
                        assert(requests[earlier.len() as int].row_group == row_group);
                    } else {
                        assert(before.pending.contains_key(other));
                        let i = choose|i: int|
                            0 <= i < earlier.len() && other == (ReadFor::FilteredColumn {
                                row_group: (#[trigger] earlier[i]).row_group,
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
    requests: Seq<ReadRequest>,
    row_group_count: int,
)
    requires
        are_initial_requests(query, all, requests, row_group_count),
    ensures
        forall|i: int|
            0 <= i < requests.len() ==> can_be_read(
                #[trigger] view_requests(requests, all.table)[i],
            ),
        view_requests(requests, all.table).no_duplicates(),
{
    let viewed = view_requests(requests, all.table);
    assert forall|i: int| 0 <= i < requests.len() implies can_be_read(#[trigger] viewed[i]) by {
        assert(can_be_read(requests[i].view_in(all.table)));
    }
    assert forall|i: int, j: int|
        0 <= i < viewed.len() && 0 <= j < viewed.len() && i != j implies viewed[i]
        != viewed[j] by {
        assert(viewed[i].row_group == requests[i].row_group);
        assert(viewed[j].row_group == requests[j].row_group);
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

/// What the operator of each worker does.
spec fn define_operators(
    query: IntegerEquals,
    all: TableReads<ReadFor>,
    column_types: Seq<ColumnType>,
    requests: Seq<Seq<Request>>,
) -> Seq<FilterColumnsFirstDefinition> {
    Seq::new(
        requests.len(),
        |w: int|
            FilterColumnsFirstDefinition {
                query,
                start: requests_of_worker(all, find_worker(all, requests), w),
                column_types,
                requests: requests[w],
            },
    )
}

/// However the initial requests are handed out, each worker can start.
proof fn every_worker_can_start(
    query: IntegerEquals,
    all: TableReads<ReadFor>,
    initial_requests: Seq<ReadRequest>,
    row_group_count: int,
    plan: RequestPlan,
    column_types: Seq<ColumnType>,
    requests: Seq<Seq<Request>>,
    w: int,
)
    requires
        query.accepts_types(column_types),
        are_initial_requests(query, all, initial_requests, row_group_count),
        plan == (RequestPlan {
            table: all.table,
            initial_requests: view_requests(initial_requests, all.table),
            can_follow: |request: Request| is_second_request(query, request),
        }),
        initial_requests.len() <= usize::MAX,
        are_handed_out(plan, requests),
        0 <= w < requests.len(),
    ensures
        can_start(define_operators(query, all, column_types, requests)[w], plan),
{
    let worker_of = find_worker(all, requests);
    let definition = define_operators(query, all, column_types, requests)[w];
    let start = definition.start;
    let first = plan.initial_requests;
    pending_requests_have_a_worker(query, all, initial_requests, row_group_count, plan, requests);
    assert forall|request: Request| #[trigger] first.contains(request) implies request.columns
        == seq![query.column] by {
        let i = first.index_of(request);
        let info = ReadFor::FilteredColumn { row_group: initial_requests[i].row_group };
        assert(all.pending.contains_key(info));
        assert(is_initial_request(query, all.table, info, all.pending[info]));
    }
    assert forall|info: ReadFor| #[trigger] start.pending.contains_key(info) implies {
        &&& is_initial_request(query, start.table, info, start.pending[info])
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
            assert(first[i] == initial_requests[i].view_in(all.table));
            let info = ReadFor::FilteredColumn { row_group: initial_requests[i].row_group };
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
    initial_requests: Seq<ReadRequest>,
    row_group_count: int,
    plan: RequestPlan,
    requests: Seq<Seq<Request>>,
)
    requires
        are_initial_requests(query, all, initial_requests, row_group_count),
        plan.initial_requests == view_requests(initial_requests, all.table),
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
                row_group: (#[trigger] initial_requests[i]).row_group,
            });
        assert(plan.initial_requests[i] == all.request(info));
        assert(plan.initial_requests.contains(all.request(info)));
    }
}

/// A batch that reached its worker is accepted, whatever came before it.
proof fn received_batches_are_accepted<B: Batch>(
    received: Seq<LocatedBatch<B>>,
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
proof fn workers_send_the_answer<B: Batch>(
    query: IntegerEquals,
    all: TableReads<ReadFor>,
    initial_requests: Seq<ReadRequest>,
    plan: RequestPlan,
    column_types: Seq<ColumnType>,
    requests: Seq<Seq<Request>>,
    received: Seq<Seq<LocatedBatch<B>>>,
    sent: Seq<Seq<B>>,
)
    requires
        are_initial_requests(query, all, initial_requests, all.table.len() as int),
        plan.initial_requests == view_requests(initial_requests, all.table),
        are_handed_out(plan, requests),
        received.len() == requests.len(),
        rows_are_at_their_reader(requests, received, true),
        operators_can_send(define_operators(query, all, column_types, requests), received, sent, true),
    ensures
        rows_of_workers(sent) == query.expected_output(table_rows(all.table)),
{
    let worker_of = find_worker(all, requests);
    let definitions = define_operators(query, all, column_types, requests);
    pending_requests_have_a_worker(
        query,
        all,
        initial_requests,
        all.table.len() as int,
        plan,
        requests,
    );
    assert forall|w: int| 0 <= w < sent.len() implies all_rows(#[trigger] sent[w]).to_multiset()
        == add_all(owed(query, requests_of_worker(all, worker_of, w))) by {
        assert(operator_can_send(definitions[w], received[w], sent[w], true));
        let history = choose|history: Seq<Taken<LocatedBatch<B>, B>>|
            {
                &&& #[trigger] definitions[w].allows(history, true)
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
    assert(all.table.take(all.table.len() as int) =~= all.table);
}

/// Creates the operator that filters, on the worker that runs it.
fn filter_on_worker<B: Batch + 'static>(
    query: IntegerEquals,
    requests: RequestSender,
    start: Ghost<TableReads<ReadFor>>,
    column_types: Ghost<Seq<ColumnType>>,
) -> (factory: VerifiedOperatorFactory<FilterColumnsFirst<B>>)
    requires
        can_start(
            FilterColumnsFirstDefinition {
                query,
                start: start@,
                column_types: column_types@,
                requests: requests.requests(),
            },
            requests.plan(),
        ),
        requests.sent().len() == 0,
        !requests.closed(),
    ensures
        factory.creates(
            FilterColumnsFirstDefinition {
                query,
                start: start@,
                column_types: column_types@,
                requests: requests.requests(),
            },
        ),
{
    let create = move || -> (operator: FilterColumnsFirst<B>)
        requires
            can_start(
                FilterColumnsFirstDefinition {
                query,
                start: start@,
                column_types: column_types@,
                requests: requests.requests(),
            },
                requests.plan(),
            ),
            requests.sent().len() == 0,
            !requests.closed(),
        ensures
            operator.invariant(),
            operator.definition() == (FilterColumnsFirstDefinition {
                query,
                start: start@,
                column_types: column_types@,
                requests: requests.requests(),
            }),
            operator.history() == Seq::<Taken<LocatedBatch<B>, B>>::empty(),
        { FilterColumnsFirst::create(query, requests, start, column_types) };
    VerifiedOperatorFactory::create_on_worker(create)
}

/// The chain that answers `query`.
pub fn answer_query<T: Table>(query: IntegerEquals, table: &T) -> (answer: Chain<T::Batch>)
    requires
        accepts_table(query, table.row_groups()),
        query.accepts_types(table.column_types()),
    ensures
        forall|sent: Seq<Seq<T::Batch>>| #[trigger]
            answer.can_send(sent, true) ==> rows_of_workers(sent) == query.expected_output(
                table_rows(table.row_groups()),
            ),
{
    let (initial_requests, Ghost(all)) = list_initial_requests(&query, table);
    let ghost first = initial_requests@;
    assert(first.len() == initial_requests.len());
    let ghost row_group_count = table.row_groups().len() as int;
    let ghost column_types = table.column_types();
    let ghost can_follow = |request: Request| is_second_request(query, request);
    proof {
        initial_requests_can_be_sent(query, all, first, row_group_count);
    }
    let (injector, senders) = table.create_injector(initial_requests, Ghost(can_follow));
    let ghost requests = injector.requests();
    let ghost plan = RequestPlan {
        table: all.table,
        initial_requests: view_requests(first, all.table),
        can_follow,
    };
    let ghost definitions = define_operators(query, all, column_types, requests);
    let mut operators: Vec<VerifiedOperatorFactory<FilterColumnsFirst<T::Batch>>> = Vec::new();
    for sender in iter: senders
        invariant
            iter.seq() == senders@,
            operators.len() == iter.index(),
            senders.len() == requests.len(),
            definitions == define_operators(query, all, column_types, requests),
            plan == (RequestPlan {
                table: all.table,
                initial_requests: view_requests(first, all.table),
                can_follow: |request: Request| is_second_request(query, request),
            }),
            are_initial_requests(query, all, first, row_group_count),
            first.len() <= usize::MAX,
            are_handed_out(plan, requests),
            query.accepts_types(column_types),
            forall|w: int|
                0 <= w < senders.len() ==> {
                    let sender = #[trigger] senders[w];
                    &&& sender.plan() == plan
                    &&& sender.requests() == requests[w]
                    &&& sender.sent() == Seq::<Request>::empty()
                    &&& !sender.closed()
                },
            forall|w: int|
                0 <= w < operators.len() ==> (#[trigger] operators[w]).creates(definitions[w]),
    {
        let ghost w = operators.len() as int;
        proof {
            every_worker_can_start(
                query,
                all,
                first,
                row_group_count,
                plan,
                column_types,
                requests,
                w,
            );
            assert(senders[w] == sender);
        }
        let IntegerEquals { column, constant, column_count } = query;
        operators.push(
            filter_on_worker(
                IntegerEquals { column, constant, column_count },
                sender,
                Ghost(definitions[w].start),
                Ghost(column_types),
            ),
        );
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
        Ghost(column_types),
    );
    let channels = rows.return_to_worker();
    proof {
        assert forall|
            sent: Seq<Seq<LocatedBatch<T::Batch>>>,
            received: Seq<Seq<LocatedBatch<T::Batch>>>,
            w: int,
            i: int,
        |
            sent.len() == rows.worker_count() && rows.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies OperatorDefinition::<
            LocatedBatch<T::Batch>,
            T::Batch,
        >::accepts(&definitions[w], received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_its_worker(sent, received, false));
            assert(rows_are_at_their_reader(requests, received, false));
            assert(are_located_for(received[w], w));
            received_batches_are_accepted(received[w], requests[w], i);
            let (batch, all) = (received[w][i], sent.flatten_alt());
            assert(received[w].to_multiset().contains(batch));
            assert(all.to_multiset().contains(batch));
            each_item_is_in_a_list(sent, all.index_of(batch));
        }
    }
    let answer = rows.chain(channels, operators, Ghost(definitions));
    proof {
        assert forall|sent: Seq<Seq<T::Batch>>| #[trigger]
            answer.can_send(sent, true) implies rows_of_workers(sent) == query.expected_output(
            table_rows(table.row_groups()),
        ) by {
            let (batches, received) = choose|
                batches: Seq<Seq<LocatedBatch<T::Batch>>>,
                received: Seq<Seq<LocatedBatch<T::Batch>>>,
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
                column_types,
                requests,
                received,
                sent,
            );
        }
    }
    answer
}

} // verus!
