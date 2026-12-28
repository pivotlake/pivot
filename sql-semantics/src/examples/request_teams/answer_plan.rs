//! The chain that runs in place of the plan in `pivot_plan`.

#[cfg(verus_only)]
use super::super::scan_table::{a_scan_is_a_projection, rows_with_columns};
use super::collect_on_all_workers::collect_on_all_workers;
#[cfg(verus_only)]
use super::collect_on_all_workers::have_the_same_rows;
use super::collect_services::ServiceTable;
#[cfg(verus_only)]
use super::collect_services::are_tables_of;
use super::find_teams::FindTeams;
#[cfg(verus_only)]
use super::find_teams::finds_teams;
#[cfg(verus_only)]
use super::join_pairs::{
    parts_of_requests_add_up, requests_with_teams, rows_without_key_do_not_matter,
};
#[cfg(verus_only)]
use super::keyed_rows::{KeyedRow, RowsForWorker, rows_in_item};
use super::keyed_rows::{Request, Service};
#[cfg(verus_only)]
use super::pivot_plan::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_output, table_count,
};
#[cfg(verus_only)]
use super::split_by_key::has_key;
use super::split_on_all_workers::split_on_all_workers;
#[cfg(verus_only)]
use super::split_on_all_workers::{has_rows_to_join, scanned_rows_are_readable};
#[cfg(verus_only)]
use crate::examples::request_teams::find_teams::find_teams_is_proved;
#[cfg(verus_only)]
use crate::facts::arrivals::{a_list_is_part_of_all, rows_of_workers_are_rows_of_items};
#[cfg(verus_only)]
use crate::facts::row_bags::{rows_of_items, rows_of_lists, same_rows_of_each};
#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, has_columns, pick_columns};
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, operator_can_send, operators_can_send, worker_count};
use crate::pipeline::chain_after::{AllSent, chain_after};
#[cfg(verus_only)]
use crate::pipeline::chain_after::{can_be_all_sent, creates_after};
#[cfg(verus_only)]
use crate::pipeline::channels::{Channels, arrives_at_any_worker};
#[cfg(verus_only)]
use crate::pipeline::column_value::{ColumnValue, is_null_or};
#[cfg(verus_only)]
use crate::pipeline::operator::{OperatorDefinition, Taken, UnarySpec, all_rows};
#[cfg(not(verus_only))]
use crate::proved_plan::ProvedPlan;
#[cfg(verus_only)]
use crate::query::{rows_of_tables, rows_of_workers, table_rows};
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::operator::read_columns;
use crate::sql::value::Rows;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, stealable_fifo};
use parquet_engine::ParquetTable;
use std::sync::Arc;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

#[cfg(not(verus_only))]
pub const PROVED_PLAN: ProvedPlan = ProvedPlan {
    output_definition: include_str!("pivot_plan.rs"),
    create_chain: answer_plan,
};

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The columns with the service and the id of a request.
spec fn request_columns() -> Seq<usize> {
    seq![1usize, 0]
}

/// The columns with the id and the team of a service.
spec fn service_columns() -> Seq<usize> {
    seq![0usize, 1]
}

/// What the operator that looks up services does, on each worker.
spec fn finding_teams(
    services: Rows,
    worker_count: nat,
) -> Seq<OperatorDefinition<RowsForWorker<Request>, RecordBatch>> {
    Seq::new(
        worker_count,
        |w: int| finds_teams(services, worker_count as int),
    )
}

/// Creates the operator that looks up services, once their tables are there.
fn find_teams_in_tables(services: Ghost<Rows>, worker_count: Ghost<int>) -> (create: impl FnOnce(
    AllSent<ServiceTable>,
) -> FindTeams)
    ensures
        forall|tables: AllSent<ServiceTable>|
            are_tables_of(tables@, services@, worker_count@)
                ==> #[trigger] creates_after(create, tables, finds_teams(services@, worker_count@)),
{
    move |tables: AllSent<ServiceTable>| -> (operator: FindTeams)
        requires
            are_tables_of(tables@, services@, worker_count@),
        ensures
            operator.invariant(),
            operator.definition() == finds_teams(services@, worker_count@),
            operator.history() == Seq::<Taken<RowsForWorker<Request>, RecordBatch>>::empty(),
        { FindTeams::create(tables, services, worker_count) }
}

/// Together the workers return the join of all rows.
proof fn found_teams_are_the_answer(
    items: Seq<Seq<RowsForWorker<Request>>>,
    received: Seq<Seq<RowsForWorker<Request>>>,
    services: Rows,
    answer: Seq<Seq<RecordBatch>>,
)
    requires
        arrives_at_any_worker(items, received, true),
        operators_can_send(finding_teams(services, received.len()), received, answer, true),
    ensures
        rows_of_workers(answer) == requests_with_teams(
            rows_of_items(items.flatten_alt(), rows_in_item()),
            services,
        ),
{
    let definitions = finding_teams(services, received.len());
    let requests_of = |list: Seq<RowsForWorker<Request>>| rows_of_items(list, rows_in_item());
    let joined = |list: Seq<RowsForWorker<Request>>|
        requests_with_teams(requests_of(list), services);
    assert forall|w: int| 0 <= w < answer.len() implies all_rows(
        #[trigger] answer[w],
    ).to_multiset() == joined(received[w]) by {
        assert(operator_can_send(definitions[w], received[w], answer[w], true));
    }
    rows_of_workers_are_rows_of_items(answer);
    same_rows_of_each(
        answer,
        |batches: Seq<RecordBatch>| all_rows(batches).to_multiset(),
        received,
        joined,
    );
    parts_of_requests_add_up(received, requests_of, services);
    rows_of_lists(received, rows_in_item::<Request>());
    have_the_same_rows(received.flatten_alt(), items.flatten_alt(), rows_in_item());
}

proof fn tables_can_be_read(tables: Seq<Arc<ParquetTable>>)
    requires
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
    ensures
        has_rows_to_join::<Request>(tables[0].rows_by_row_group(), request_columns()),
        has_rows_to_join::<Service>(tables[1].rows_by_row_group(), service_columns()),
{
    let (requests, services) = (tables[0].rows_by_row_group(), tables[1].rows_by_row_group());
    assert forall|row_group: int, i: int|
        0 <= row_group < requests.len() && 0 <= i < requests[row_group].len() implies {
        let row = #[trigger] requests[row_group][i];
        &&& has_columns(row, request_columns())
        &&& Request::is_readable(pick_columns(row, request_columns()))
    } by {
        let row = tables[0].rows_by_row_group()[row_group][i];
        assert(accepts_row(0, row));
        let picked = pick_columns(row, request_columns());
        assert(picked[0] == row[1] && picked[1] == row[0]);
    }
    assert forall|row_group: int, i: int|
        0 <= row_group < services.len() && 0 <= i < services[row_group].len() implies {
        let row = #[trigger] services[row_group][i];
        &&& has_columns(row, service_columns())
        &&& Service::is_readable(pick_columns(row, service_columns()))
    } by {
        let row = tables[1].rows_by_row_group()[row_group][i];
        assert(accepts_row(1, row));
        let picked = pick_columns(row, service_columns());
        assert(picked[0] == row[0] && picked[1] == row[1]);
    }
}

/// Returns the rows that the plan returns.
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
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> rows_of_workers(sent) == plan_output(
                rows_of_tables(tables@),
                constants.rows()[0],
                functions@,
            ),
{
    let ghost all_requests = rows_with_columns(tables[0].rows_by_row_group(), request_columns());
    let ghost all_services = rows_with_columns(tables[1].rows_by_row_group(), service_columns());
    let ghost (requests, services) = (
        all_requests.filter(has_key()),
        all_services.filter(has_key()),
    );
    proof {
        tables_can_be_read(tables@);
        let (requested, serviced) = (tables[0].column_types(), tables[1].column_types());
        assert(accepts_table_types(0, requested) && accepts_table_types(1, serviced));
        assert(pick_columns(requested, request_columns()) =~= Request::row_types());
        assert(pick_columns(serviced, service_columns()) =~= Service::row_types());
    }
    let worker_count = dispatcher.worker_count();
    let columns = vec![0, 1];
    assert(columns@ =~= service_columns());
    let split_services = split_on_all_workers::<Service>(dispatcher, &tables[1], columns);
    let service_tables = collect_on_all_workers(split_services, Ghost(services));

    let columns = vec![1, 0];
    assert(columns@ =~= request_columns());
    let split_requests = split_on_all_workers::<Request>(dispatcher, &tables[0], columns);
    let ghost definitions = |all: Seq<ServiceTable>|
        finding_teams(services, worker_count as nat);
    let mut create = Vec::new();
    for worker in 0..worker_count
        invariant
            create.len() == worker,
            forall|all_tables: AllSent<ServiceTable>, w: int|
                are_tables_of(all_tables@, services, worker_count as int) && 0 <= w < create.len()
                    ==> #[trigger] creates_after(
                    create[w],
                    all_tables,
                    finds_teams(services, worker_count as int),
                ),
    {
        create.push(find_teams_in_tables(Ghost(services), Ghost(worker_count as int)));
    }
    let channels = stealable_fifo(split_requests.dispatcher().topology());
    proof {
        assert forall|
            all: Seq<ServiceTable>,
            sent: Seq<Seq<RowsForWorker<Request>>>,
            received: Seq<Seq<RowsForWorker<Request>>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(service_tables, all) && sent.len() == worker_count
                && split_requests.can_send(sent, false) && #[trigger] channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() implies (
                definitions(all)[w].accepts)(
                received[w].take(i),
                #[trigger] received[w][i],
            ) by {
            assert(arrives_at_any_worker(sent, received, false));
            let (item, all_items) = (received[w][i], sent.flatten_alt());
            a_list_is_part_of_all(received, w, i);
            assert(received.flatten_alt().to_multiset().contains(item));
            assert(all_items.to_multiset().contains(item));
            assert(all_items[all_items.index_of(item)] == item);
        }
    }
    proof {
        find_teams_is_proved();
    }
    let answer = chain_after(
        split_requests,
        service_tables,
        channels,
        create,
        Ghost(definitions),
    );
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies rows_of_workers(sent) == plan_output(
            rows_of_tables(tables@),
            constants.rows()[0],
            functions@,
        ) by {
            let (all, split, received) = choose|
                all: Seq<ServiceTable>,
                split: Seq<Seq<RowsForWorker<Request>>>,
                received: Seq<Seq<RowsForWorker<Request>>>,
            |
                {
                    &&& #[trigger] can_be_all_sent(service_tables, all)
                    &&& split.len() == worker_count
                    &&& #[trigger] split_requests.can_send(split, true)
                    &&& #[trigger] channels.can_deliver(split, received, true)
                    &&& operators_can_send(definitions(all), received, sent, true)
                };
            assert(arrives_at_any_worker(split, received, true));
            found_teams_are_the_answer(split, received, services, sent);
            scanned_rows_are_readable::<Request>(tables[0].rows_by_row_group(), request_columns());
            scanned_rows_are_readable::<Service>(tables[1].rows_by_row_group(), service_columns());
            rows_without_key_do_not_matter(all_requests, all_services);
            a_scan_is_a_projection(tables[0].rows_by_row_group(), request_columns());
            a_scan_is_a_projection(tables[1].rows_by_row_group(), service_columns());
            assert(read_columns(request_columns()) =~= seq![
                Expression::Column(1),
                Expression::Column(0),
            ]);
            assert(read_columns(service_columns()) =~= seq![
                Expression::Column(0),
                Expression::Column(1),
            ]);
        }
    }
    answer
}

} // verus!
