//! The chain that runs in place of the plan in `pivot_plan`.

#[cfg(verus_only)]
use super::super::scan_table::{a_scan_is_a_projection, rows_with_columns};
#[cfg(verus_only)]
use super::join_pairs::{
    joins_of_workers_add_up, requests_with_teams, rows_without_key_do_not_matter,
};
use super::join_requests::JoinRequests;
#[cfg(verus_only)]
use super::join_requests::JoinRequestsDefinition;
#[cfg(verus_only)]
use super::keyed_rows::{
    KeyedRow, RowsForWorker, are_rows_for, is_row_for, requests_in, services_in,
};
use super::keyed_rows::{Request, Service};
#[cfg(verus_only)]
use super::pivot_plan::{
    accepts_constants, accepts_functions, accepts_row, plan_output, table_count,
};
#[cfg(verus_only)]
use super::split_by_key::has_key;
use super::split_on_all_workers::split_on_all_workers;
#[cfg(verus_only)]
use super::split_on_all_workers::{has_rows_to_join, scanned_rows_are_readable};
#[cfg(verus_only)]
use crate::facts::arrivals::{
    a_list_is_part_of_all, all_items_arrive, each_item_is_in_a_list,
    received_items_are_for_the_worker, rows_of_workers_are_rows_of_items,
};
#[cfg(verus_only)]
use crate::facts::projected_rows::read_columns;
#[cfg(verus_only)]
use crate::facts::row_bags::{
    fewer_items_have_fewer_rows, find_item_with_row, rows_of_both, rows_of_items, rows_of_lists,
    same_rows_of_each,
};
#[cfg(verus_only)]
use crate::pipeline::batch::{Batch, ColumnValue, has_columns, is_null_or, pick_columns};
use crate::pipeline::chain::{Chain, VerifiedOperatorFactory};
#[cfg(verus_only)]
use crate::pipeline::chain::{
    ReturnsToWorker, are_items_of_both, arrives_at_its_worker, operator_can_send,
    operators_can_send,
};
#[cfg(verus_only)]
use crate::pipeline::verified_operator::{OperatorDefinition, all_rows};
#[cfg(not(verus_only))]
use crate::proved_plan::ProvedPlan;
#[cfg(verus_only)]
use crate::query::{have_same_workers, rows_of_tables, rows_of_workers, table_rows};
#[cfg(not(verus_only))]
use crate::scan::parquet_scan::ParquetScan;
use crate::scan::scan_operators::Table;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

#[cfg(not(verus_only))]
pub const PROVED_PLAN: ProvedPlan = ProvedPlan {
    output_definition: include_str!("pivot_plan.rs"),
    create_chain: answer_plan::<ParquetScan>,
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

/// What the joining operator of each worker does.
spec fn joining(worker_count: nat) -> Seq<JoinRequestsDefinition> {
    Seq::new(worker_count, |w: int| JoinRequestsDefinition {  })
}

/// Whether `items` are right, and once all are there, have the rows of both tables.
spec fn have_both_tables(
    items: Seq<Seq<RowsForWorker>>,
    requests: Rows,
    services: Rows,
    is_finished: bool,
) -> bool {
    let all = items.flatten_alt();
    &&& forall|i: int| 0 <= i < all.len() ==> (#[trigger] all[i]).is_right(items.len() as int)
    &&& is_finished ==> {
        &&& rows_of_items(all, requests_in()) == requests
        &&& rows_of_items(all, services_in()) == services
    }
}

proof fn both_tables_are_sent(
    from_requests: Seq<Seq<RowsForWorker>>,
    from_services: Seq<Seq<RowsForWorker>>,
    items: Seq<Seq<RowsForWorker>>,
    requests: Rows,
    services: Rows,
    is_finished: bool,
)
    requires
        from_requests.len() == items.len(),
        from_services.len() == items.len(),
        have_both_tables(from_requests, requests, Multiset::empty(), is_finished),
        have_both_tables(from_services, Multiset::empty(), services, is_finished),
        are_items_of_both(from_requests, from_services, items, is_finished),
    ensures
        have_both_tables(items, requests, services, is_finished),
{
    let (first, second) = (from_requests.flatten_alt(), from_services.flatten_alt());
    let (all, both) = (items.flatten_alt(), first + second);
    assert forall|i: int| 0 <= i < all.len() implies (#[trigger] all[i]).is_right(
        items.len() as int,
    ) by {
        assert(all.to_multiset().contains(all[i]));
        assert(both.to_multiset().contains(all[i]));
        let j = both.index_of(all[i]);
        assert(both[j] == all[i]);
        if j < first.len() {
            assert(first[j] == all[i]);
        } else {
            assert(second[j - first.len()] == all[i]);
        }
    }
    if is_finished {
        rows_of_both(first, second, requests_in());
        rows_of_both(first, second, services_in());
        fewer_items_have_fewer_rows(all, both, requests_in());
        fewer_items_have_fewer_rows(both, all, requests_in());
        fewer_items_have_fewer_rows(all, both, services_in());
        fewer_items_have_fewer_rows(both, all, services_in());
        assert(rows_of_items(all, requests_in()) =~= requests);
        assert(rows_of_items(all, services_in()) =~= services);
    }
}

/// The rows that arrive at a worker are the ones it joins.
proof fn received_rows_are_for_the_worker(
    items: Seq<Seq<RowsForWorker>>,
    received: Seq<Seq<RowsForWorker>>,
    requests: Rows,
    services: Rows,
    w: int,
)
    requires
        have_both_tables(items, requests, services, true),
        arrives_at_its_worker(items, received, true),
        0 <= w < received.len(),
    ensures
        are_rows_for(rows_of_items(received[w], requests_in()), w, received.len() as int),
        are_rows_for(rows_of_items(received[w], services_in()), w, received.len() as int),
{
    let all = items.flatten_alt();
    received_items_are_for_the_worker(items, received, w, true);
    assert forall|i: int| 0 <= i < received[w].len() implies (#[trigger] received[w][i]).is_right(
        items.len() as int,
    ) && received[w][i].worker == w by {
        let item = received[w][i];
        assert(item.worker() == w);
        assert(received[w].to_multiset().contains(item));
        assert(all.to_multiset().contains(item));
        assert(all[all.index_of(item)] == item);
    }
    assert forall|row: Row| #[trigger]
        rows_of_items(received[w], requests_in()).count(
            row,
        ) > 0 implies is_row_for(row, w, received.len() as int) by {
        let i = find_item_with_row(received[w], requests_in(), row);
        assert(received[w][i].is_right(items.len() as int));
    }
    assert forall|row: Row| #[trigger]
        rows_of_items(received[w], services_in()).count(
            row,
        ) > 0 implies is_row_for(row, w, received.len() as int) by {
        let i = find_item_with_row(received[w], services_in(), row);
        assert(received[w][i].is_right(items.len() as int));
    }
}

/// Together the workers return the join of all rows.
proof fn joined_rows_are_the_answer<B: Batch>(
    requests: Rows,
    services: Rows,
    items: Seq<Seq<RowsForWorker>>,
    received: Seq<Seq<RowsForWorker>>,
    answer: Seq<Seq<B>>,
)
    requires
        have_both_tables(items, requests, services, true),
        arrives_at_its_worker(items, received, true),
        operators_can_send(joining(received.len()), received, answer, true),
    ensures
        rows_of_workers(answer) == requests_with_teams(requests, services),
{
    let requests_of = |list: Seq<RowsForWorker>| rows_of_items(list, requests_in());
    let services_of = |list: Seq<RowsForWorker>| rows_of_items(list, services_in());
    let definitions = joining(received.len());
    assert forall|w: int| 0 <= w < received.len() implies {
        &&& are_rows_for(requests_of(#[trigger] received[w]), w, received.len() as int)
        &&& are_rows_for(services_of(received[w]), w, received.len() as int)
    } by {
        received_rows_are_for_the_worker(items, received, requests, services, w);
    }
    joins_of_workers_add_up(received, requests_of, services_of);

    let (all, all_received) = (items.flatten_alt(), received.flatten_alt());
    all_items_arrive(items, received);
    fewer_items_have_fewer_rows(all, all_received, requests_in());
    fewer_items_have_fewer_rows(all_received, all, requests_in());
    fewer_items_have_fewer_rows(all, all_received, services_in());
    fewer_items_have_fewer_rows(all_received, all, services_in());
    assert(rows_of_items(all_received, requests_in()) =~= requests);
    assert(rows_of_items(all_received, services_in()) =~= services);
    rows_of_lists(received, requests_in());
    rows_of_lists(received, services_in());

    let joined = |list: Seq<RowsForWorker>| requests_with_teams(requests_of(list), services_of(list));
    assert forall|w: int| 0 <= w < answer.len() implies all_rows(
        #[trigger] answer[w],
    ).to_multiset() == joined(received[w]) by {
        assert(operator_can_send(definitions[w], received[w], answer[w], true));
    }
    rows_of_workers_are_rows_of_items(answer);
    same_rows_of_each(
        answer,
        |batches: Seq<B>| all_rows(batches).to_multiset(),
        received,
        joined,
    );
}

proof fn tables_can_be_read<T: Table>(tables: Seq<T>)
    requires
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].row_groups().len() && 0
                <= row < tables[table].row_groups()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].row_groups()[row_group][row],
            ),
    ensures
        has_rows_to_join::<Request>(tables[0].row_groups(), request_columns()),
        has_rows_to_join::<Service>(tables[1].row_groups(), service_columns()),
{
    let (requests, services) = (tables[0].row_groups(), tables[1].row_groups());
    assert forall|row_group: int, i: int|
        0 <= row_group < requests.len() && 0 <= i < requests[row_group].len() implies {
        let row = #[trigger] requests[row_group][i];
        &&& has_columns(row, request_columns())
        &&& Request::is_readable(pick_columns(row, request_columns()))
    } by {
        let row = tables[0].row_groups()[row_group][i];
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
        let row = tables[1].row_groups()[row_group][i];
        assert(accepts_row(1, row));
        let picked = pick_columns(row, service_columns());
        assert(picked[0] == row[0] && picked[1] == row[1]);
    }
}

/// Returns the rows that the plan returns.
pub fn answer_plan<T: Table>(
    constants: &T::Batch,
    tables: &[T],
    functions: &[PivotFunction],
) -> (answer: Chain<T::Batch>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_functions(functions@),
        tables.len() == table_count(),
        have_same_workers(tables@),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].row_groups().len() && 0
                <= row < tables[table].row_groups()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].row_groups()[row_group][row],
            ),
    ensures
        forall|sent: Seq<Seq<T::Batch>>| #[trigger]
            answer.can_send(sent, true) ==> rows_of_workers(sent) == plan_output(
                rows_of_tables(tables@),
                constants.rows()[0],
                functions@,
            ),
{
    let ghost all_requests = rows_with_columns(tables[0].row_groups(), request_columns());
    let ghost all_services = rows_with_columns(tables[1].row_groups(), service_columns());
    let ghost (requests, services) = (
        all_requests.filter(has_key()),
        all_services.filter(has_key()),
    );
    proof {
        tables_can_be_read(tables@);
    }
    let worker_count = tables[0].count_workers();
    let columns = vec![1, 0];
    assert(columns@ =~= request_columns());
    let from_requests = split_on_all_workers::<T, Request>(&tables[0], columns);
    let columns = vec![0, 1];
    assert(columns@ =~= service_columns());
    let from_services = split_on_all_workers::<T, Service>(&tables[1], columns);
    let items = from_requests.union_all(from_services);
    proof {
        assert forall|sent: Seq<Seq<RowsForWorker>>, is_finished: bool|
            sent.len() == worker_count && #[trigger] items.can_send(
                sent,
                is_finished,
            ) implies have_both_tables(sent, requests, services, is_finished) by {
            let (first, second) = choose|
                first: Seq<Seq<RowsForWorker>>,
                second: Seq<Seq<RowsForWorker>>,
            |
                {
                    &&& first.len() == second.len() == worker_count
                    &&& #[trigger] from_requests.can_send(first, is_finished)
                    &&& #[trigger] from_services.can_send(second, is_finished)
                    &&& are_items_of_both(first, second, sent, is_finished)
                };
            both_tables_are_sent(first, second, sent, requests, services, is_finished);
        }
    }

    let ghost definitions = joining(worker_count as nat);
    let mut joiners: Vec<VerifiedOperatorFactory<JoinRequests<T::Batch>>> = Vec::new();
    for worker in 0..worker_count
        invariant
            joiners.len() == worker,
            definitions == joining(worker_count as nat),
            forall|w: int|
                0 <= w < joiners.len() ==> (#[trigger] joiners[w]).creates(definitions[w]),
    {
        joiners.push(VerifiedOperatorFactory::from_operator(JoinRequests::create()));
    }
    let channels = items.return_to_worker();
    proof {
        assert forall|sent: Seq<Seq<RowsForWorker>>, w: int, i: int|
            sent.len() == worker_count && items.can_send(sent, false) && 0 <= w < sent.len() && 0
                <= i < sent[w].len() implies channels.can_carry(#[trigger] sent[w][i]) by {
            a_list_is_part_of_all(sent, w, i);
            let all = sent.flatten_alt();
            assert(all[all.index_of(sent[w][i])].is_right(worker_count as int));
        }
    }
    let answer = items.chain(channels, joiners, Ghost(definitions));
    proof {
        assert forall|sent: Seq<Seq<T::Batch>>| #[trigger]
            answer.can_send(sent, true) implies rows_of_workers(sent) == plan_output(
            rows_of_tables(tables@),
            constants.rows()[0],
            functions@,
        ) by {
            let (split, received) = choose|
                split: Seq<Seq<RowsForWorker>>,
                received: Seq<Seq<RowsForWorker>>,
            |
                {
                    &&& split.len() == worker_count
                    &&& #[trigger] items.can_send(split, true)
                    &&& #[trigger] channels.can_deliver(split, received, true)
                    &&& operators_can_send(definitions, received, sent, true)
                };
            assert(arrives_at_its_worker(split, received, true));
            joined_rows_are_the_answer(requests, services, split, received, sent);
            scanned_rows_are_readable::<Request>(tables[0].row_groups(), request_columns());
            scanned_rows_are_readable::<Service>(tables[1].row_groups(), service_columns());
            rows_without_key_do_not_matter(all_requests, all_services);
            a_scan_is_a_projection(tables[0].row_groups(), request_columns());
            a_scan_is_a_projection(tables[1].row_groups(), service_columns());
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
