//! Answers a pricing summary: sums over the rows shipped up to a date, by return flag and line
//! status. Each worker adds up the rows of the row groups it reads, straight from their pages,
//! and one worker adds up what the others have and sends the answer.

mod bits;
mod buckets;
mod codes;
mod columns;
mod gather;
mod keys;
mod merger;
mod model;
mod pages;
mod part_rows;
mod prices;
mod row_group;
mod row_values;
mod shorts;
mod summer;
mod sums;

use crate::accepts_constant_types;
use crate::accepts_constants;
use crate::accepts_functions;
use crate::accepts_row;
use crate::accepts_table_types;
use crate::plan_answers;
use crate::table_count;
use arrow_array::RecordBatch;
use dispatch::DataFlowDispatcher;
use dispatch::return_to_worker_mpsc;
use merger::MergerFactory;
use merger::merger_is_proved;
use merger::merges_sums;
use model::Partial;
use model::accepts_constant_batch;
use model::accepts_table;
use model::answers_for;
use model::is_scan_request;
use model::plan_prepares_and_answers;
use model::prepare;
use model::rows_of_shares;
use model::rows_summed;
use model::share_rows;
use model::shares_are_the_table;
use parquet_engine::DecompressedPage;
use parquet_engine::ParquetTable;
use parquet_engine::QueryRowGroupMetadata;
use parquet_engine::RangeCutterFactory;
use parquet_engine::ScanEqualityPredicate;
use parquet_engine::WorkerAllocator;
use sql_semantics::examples::return_rows::pages_return;
use sql_semantics::facts::arrivals::a_list_is_part_of_all;
use sql_semantics::facts::arrivals::each_item_is_in_a_list;
use sql_semantics::facts::merged_lists::merged_items_are_those_of_all_lists;
use sql_semantics::facts::row_bags::fewer_items_have_fewer_rows;
use sql_semantics::facts::row_bags::rows_of_both;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain::BoxedChain;
use sql_semantics::pipeline::chain::Chain;
use sql_semantics::pipeline::chain::definitions_of;
use sql_semantics::pipeline::chain::one_worker_can_send;
use sql_semantics::pipeline::chain::operator_can_send;
use sql_semantics::pipeline::chain::operators_can_send;
use sql_semantics::pipeline::chain::worker_count;
use sql_semantics::pipeline::channels::Channels;
use sql_semantics::pipeline::channels::WorkerIdOutputSpec;
use sql_semantics::pipeline::channels::arrives_at_its_worker;
use sql_semantics::pipeline::channels::is_merged_from;
use sql_semantics::pipeline::operator::OperatorDefinition;
use sql_semantics::pipeline::operator::Taken;
use sql_semantics::pipeline::operator::UnaryFactorySpec;
use sql_semantics::pipeline::operator::all_rows;
use sql_semantics::pipeline::operator::builds;
use sql_semantics::pipeline::operator::items_sent;
use sql_semantics::pipeline::operator::items_taken;
use sql_semantics::query::arrive_in_order;
use sql_semantics::query::is_an_answer;
use sql_semantics::query::rows_of_tables;
use sql_semantics::query::table_rows;
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::scan::predicate::conditions_of;
use sql_semantics::scan::request_injector::RequestInjector;
use sql_semantics::scan::request_injector::RequestPlan;
use sql_semantics::scan::request_injector::RequestSender;
use sql_semantics::scan::request_injector::are_handed_out;
use sql_semantics::scan::scan_operators::PageOfRequest;
use sql_semantics::scan::scan_operators::are_pages_of;
use sql_semantics::scan::scan_operators::are_same_page;
use sql_semantics::scan::scan_operators::cuts_requests;
use sql_semantics::scan::table_reads::ReadRequest;
use sql_semantics::scan::table_reads::Request;
use sql_semantics::scan::table_reads::can_be_read;
use sql_semantics::scan::table_reads::requests_of;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::value::Row;
use sql_semantics::sql::value::Rows;
use std::sync::Arc;
use summer::SummerFactory;
use summer::Summing;
use summer::scan_plan;
use summer::summer_is_proved;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The table that the plan reads.
spec fn find_scanned_table(tables: Seq<Arc<ParquetTable>>) -> ParquetTable {
    *tables[0]
}

/// What the summing operator of each worker sums up, if `requests[w]` is all that worker `w` reads.
spec fn summing_of_workers(table: ParquetTable, constants: Row, requests: Seq<Seq<Request>>) -> Seq<Summing> {
    Seq::new(
        requests.len(),
        |w: int|
            Summing { table, constants, worker: w, worker_count: requests.len() as int, requests: requests[w] },
    )
}

spec fn summing_definitions(table: ParquetTable, constants: Row, requests: Seq<Seq<Request>>) -> Seq<
    OperatorDefinition<DecompressedPage, Partial>,
> {
    Seq::new(requests.len(), |w: int| summing_of_workers(table, constants, requests)[w].definition())
}

/// Whether the sums of all workers are right, and once they are finished, those of all of `prepared`.
spec fn are_partial_sums_of(partials: Seq<Seq<Partial>>, prepared: Rows, constants: Row, is_finished: bool) -> bool {
    &&& forall|w: int, i: int|
        0 <= w < partials.len() && 0 <= i < partials[w].len() ==> (#[trigger] partials[w][i]).is_right(constants)
    &&& is_finished ==> rows_of_items(partials.flatten_alt(), rows_summed()) == prepared
}

/// If each worker summed up its share of the row groups, the first workers together summed up
/// their shares.
proof fn worker_sums_are_shares(
    partials: Seq<Seq<Partial>>,
    table: Seq<Seq<Row>>,
    constants: Row,
    worker_count: int,
)
    requires
        forall|w: int|
            0 <= w < partials.len() ==> rows_of_items(#[trigger] partials[w], rows_summed()) == share_rows(
                table,
                constants,
                w,
                worker_count,
            ),
    ensures
        rows_of_items(partials.flatten_alt(), rows_summed()) == rows_of_shares(
            table,
            constants,
            worker_count,
            partials.len() as int,
            table.len() as int,
        ),
    decreases partials.len(),
{
    if partials.len() > 0 {
        let earlier = partials.drop_last();
        assert forall|w: int| 0 <= w < earlier.len() implies rows_of_items(#[trigger] earlier[w], rows_summed())
            == share_rows(table, constants, w, worker_count) by {
            assert(earlier[w] == partials[w]);
        }
        worker_sums_are_shares(earlier, table, constants, worker_count);
        assert(partials.flatten_alt() == earlier.flatten_alt() + partials.last());
        rows_of_both(earlier.flatten_alt(), partials.last(), rows_summed());
    }
}

/// The workers send right sums, and at the end those of all rows of the table.
proof fn sent_sums_are_right(
    table: ParquetTable,
    constants: Row,
    requests: Seq<Seq<Request>>,
    scanned: Seq<Seq<DecompressedPage>>,
    read: Seq<Seq<DecompressedPage>>,
    partials: Seq<Seq<Partial>>,
    is_finished: bool,
)
    requires
        requests.len() > 0,
        are_pages_of(scanned.flatten_alt(), requests, is_finished),
        arrives_at_its_worker(scanned, read, is_finished),
        operators_can_send(summing_definitions(table, constants, requests), read, partials, is_finished),
    ensures
        are_partial_sums_of(
            partials,
            prepare(table_rows(table.rows_by_row_group()), constants),
            constants,
            is_finished,
        ),
{
    let definitions = summing_definitions(table, constants, requests);
    let summing = summing_of_workers(table, constants, requests);
    let worker_count = requests.len() as int;
    let row_groups = table.rows_by_row_group();
    assert forall|w: int, i: int| 0 <= w < partials.len() && 0 <= i < partials[w].len() implies (
    #[trigger] partials[w][i]).is_right(constants) by {
        assert(operator_can_send(definitions[w], read[w], partials[w], is_finished));
    }
    if is_finished {
        assert forall|w: int| 0 <= w < partials.len() implies rows_of_items(#[trigger] partials[w], rows_summed())
            == share_rows(row_groups, constants, w, worker_count) by {
            assert(operator_can_send(definitions[w], read[w], partials[w], true));
            pages_return(scanned, read, requests, w, true);
            assert(summing[w].has_all_pages(read[w]));
        }
        worker_sums_are_shares(partials, row_groups, constants, worker_count);
        shares_are_the_table(row_groups, constants, worker_count, row_groups.len() as int);
        assert(row_groups.take(row_groups.len() as int) =~= row_groups);
    }
}

/// The worker that gets all sums sends the answer, and the others send nothing.
proof fn one_worker_sends_the_answer(
    prepared: Rows,
    constants: Row,
    worker: int,
    partials: Seq<Seq<Partial>>,
    answer: Seq<Seq<RecordBatch>>,
)
    requires
        are_partial_sums_of(partials, prepared, constants, true),
        one_worker_can_send(merges_sums(constants), worker, partials, answer, true),
    ensures
        is_an_answer(answer, answers_for(prepared, constants)),
{
    let definition = merges_sums(constants);
    let (received, sources) = choose|received: Seq<Partial>, sources: Seq<int>|
        {
            &&& #[trigger] is_merged_from(received, partials, sources, true)
            &&& operator_can_send(definition, received, answer[worker], true)
        };
    let all = partials.flatten_alt();
    merged_items_are_those_of_all_lists(received, partials, sources, true);
    fewer_items_have_fewer_rows(received, all, rows_summed());
    fewer_items_have_fewer_rows(all, received, rows_summed());
    assert(rows_of_items(received, rows_summed()) =~= prepared);
    assert forall|other: int| 0 <= other < answer.len() && other != worker implies all_rows(
        #[trigger] answer[other],
    ).len() == 0 by {
        assert(answer[other] =~= Seq::empty());
        assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::empty());
    }
    assert(arrive_in_order(answer, all_rows(answer[worker])));
}

/// Returns rows that the plan may return, in an order that it may return them in.
pub fn answer_plan(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
) -> (answer: BoxedChain<RecordBatch>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0 <= row
                < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(table, (#[trigger] tables[table]).column_types()),
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let table = &tables[0];
    let ghost scanned_table = find_scanned_table(tables@);
    let ghost row_groups = table.rows_by_row_group();
    let ghost constant_row = constants.rows()[0];
    let ghost prepared = prepare(table_rows(row_groups), constant_row);
    proof {
        plan_prepares_and_answers(rows_of_tables(tables@), constant_row, functions@);
        assert(rows_of_tables(tables@)[0] == table_rows(row_groups));
        assert(accepts_table_types(0, tables[0].column_types()));
        assert forall|row_group: int, i: int|
            0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len() implies accepts_row(
            0,
            #[trigger] row_groups[row_group][i],
        ) by {
            assert(accepts_row(0, tables[0].rows_by_row_group()[row_group][i]));
        }
        assert(accepts_table(scanned_table));
    }
    let initial_requests: Vec<QueryRowGroupMetadata> = Vec::new();
    let ghost plan = scan_plan(scanned_table);
    proof {
        assert(requests_of(initial_requests@) =~= Seq::empty());
    }
    let (injector, senders) = RequestInjector::create(dispatcher, table, initial_requests, Ghost(plan.can_follow));
    let ghost requests = injector.requests();
    let ghost all_senders = senders@;
    let pages = injector.read_pages(dispatcher);
    let worker_count = dispatcher.worker_count();
    let ghost summing = summing_of_workers(scanned_table, constant_row, requests);
    let ghost definitions = summing_definitions(scanned_table, constant_row, requests);
    let no_conditions: Arc<Vec<ScanEqualityPredicate>> = Arc::new(Vec::new());
    let mut summers: Vec<SummerFactory> = Vec::new();
    let mut worker: usize = 0;
    for sender in iter: senders
        invariant
            iter.seq() == all_senders,
            worker == iter.index(),
            summers.len() == worker,
            all_senders.len() == worker_count == requests.len(),
            scanned_table == **table,
            constant_row == constants.rows()[0],
            accepts_table(scanned_table),
            accepts_constant_batch(*constants),
            plan == scan_plan(scanned_table),
            no_conditions@ == Seq::<ScanEqualityPredicate>::empty(),
            summing == summing_of_workers(scanned_table, constant_row, requests),
            definitions == summing_definitions(scanned_table, constant_row, requests),
            are_handed_out(plan, requests),
            forall|w: int|
                0 <= w < all_senders.len() ==> {
                    let sender = #[trigger] all_senders[w];
                    &&& sender.plan() == plan
                    &&& sender.requests() == requests[w]
                    &&& sender.sent() == Seq::<Request>::empty()
                    &&& !sender.closed()
                },
            forall|w: int| 0 <= w < summers.len() ==> builds(#[trigger] summers[w], definitions[w]),
    {
        let cutter = RangeCutterFactory {
            eq_predicates: no_conditions.clone(),
            outstanding_row_groups: None,
            allocator: Arc::new(WorkerAllocator::new()),
            keep_dictionary_pages: true,
        };
        let summer = SummerFactory {
            table: table.clone(),
            constants: constants.clone(),
            requests: sender,
            worker,
            worker_count,
            cutter,
            summing: Ghost(summing[worker as int]),
        };
        proof {
            assert(sender == all_senders[worker as int]);
            assert(conditions_of(cutter.eq_predicates@) =~= Seq::<Expression>::empty());
            assert(builds(cutter, cuts_requests(Seq::<Expression>::empty())));
            assert forall|request: Request| #[trigger]
                requests[worker as int].contains(request) implies is_scan_request(scanned_table, request)
                && can_be_read(request) by {
                let i = requests[worker as int].index_of(request);
                assert(requests[worker as int][i] == request);
            }
            assert(summer.can_build());
            assert(summer.definition() == definitions[worker as int]);
        }
        summers.push(summer);
        worker = worker + 1;
    }
    let page_channels = return_to_worker_mpsc(worker_count);
    proof {
        assert forall|sent: Seq<Seq<DecompressedPage>>, w: int, i: int|
            sent.len() == worker_count && pages.can_send(sent, false) && 0 <= w < sent.len() && 0 <= i
                < sent[w].len() implies page_channels.can_carry(#[trigger] sent[w][i]) by {
            let all = sent.flatten_alt();
            a_list_is_part_of_all(sent, w, i);
            let k = all.index_of(sent[w][i]);
            assert(0 <= all[k].worker() < worker_count);
        }
        assert forall|sent: Seq<Seq<DecompressedPage>>, read: Seq<Seq<DecompressedPage>>, w: int, i: int|
            sent.len() == worker_count && pages.can_send(sent, false) && #[trigger] page_channels.can_deliver(
                sent,
                read,
                false,
            ) && 0 <= w < read.len() && 0 <= i < read[w].len() implies (summers[w].definition().accepts)(
            read[w].take(i),
            #[trigger] read[w][i],
        ) by {
            assert(arrives_at_its_worker(sent, read, false));
            pages_return(sent, read, requests, w, false);
            assert(builds(summers[w], definitions[w]));
            assert forall|k: int| 0 <= k < read[w].take(i).len() implies (#[trigger] read[w].take(i)[k]).worker()
                == w && !are_same_page(read[w].take(i)[k], read[w][i]) by {
                assert(read[w].take(i)[k] == read[w][k]);
                assert(!are_same_page(read[w][k], read[w][i]));
            }
        }
        summer_is_proved();
        assert(definitions_of(summers@) =~= definitions);
    }
    let partials = pages.chain(page_channels, summers).boxed();
    proof {
        assert forall|sent: Seq<Seq<Partial>>, is_finished: bool| #[trigger]
            partials.can_send(sent, is_finished) implies are_partial_sums_of(
            sent,
            prepared,
            constant_row,
            is_finished,
        ) by {
            let (scanned, read) = choose|scanned: Seq<Seq<DecompressedPage>>, read: Seq<Seq<DecompressedPage>>|
                {
                    &&& scanned.len() == worker_count
                    &&& #[trigger] pages.can_send(scanned, is_finished)
                    &&& #[trigger] page_channels.can_deliver(scanned, read, is_finished)
                    &&& operators_can_send(definitions, read, sent, is_finished)
                };
            assert(arrives_at_its_worker(scanned, read, is_finished));
            sent_sums_are_right(scanned_table, constant_row, requests, scanned, read, sent, is_finished);
        }
    }
    let merging_worker = dispatcher.next_worker();
    proof {
        merger_is_proved();
        assert forall|sent: Seq<Seq<Partial>>, received: Seq<Partial>, sources: Seq<int>, i: int|
            {
                &&& sent.len() == worker_count
                &&& partials.can_send(sent, false)
                &&& #[trigger] is_merged_from(received, sent, sources, false)
                &&& 0 <= i < received.len()
            } implies (merges_sums(constant_row).accepts)(received.take(i), #[trigger] received[i]) by {
            merged_items_are_those_of_all_lists(received, sent, sources, false);
            let all = sent.flatten_alt();
            assert(received.to_multiset().count(received[i]) > 0);
            assert(all.to_multiset().contains(received[i]));
            each_item_is_in_a_list(sent, all.index_of(received[i]));
        }
    }
    let answer = partials.chain_on_single_worker(
        merging_worker,
        MergerFactory { constants: Ghost(constant_row) },
    ).boxed();
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] answer.can_send(sent, true) implies is_an_answer(
            sent,
            plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
        ) by {
            let summed = choose|summed: Seq<Seq<Partial>>|
                {
                    &&& summed.len() == sent.len() == worker_count
                    &&& #[trigger] partials.can_send(summed, true)
                    &&& one_worker_can_send(merges_sums(constant_row), merging_worker as int, summed, sent, true)
                };
            one_worker_sends_the_answer(prepared, constant_row, merging_worker as int, summed, sent);
        }
    }
    answer
}

} // verus!
