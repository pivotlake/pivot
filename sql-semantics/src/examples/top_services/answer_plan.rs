//! The chain that runs in place of the plan in `pivot_plan`.

#[cfg(verus_only)]
use super::super::log_counts::log_rows::{
    by_service, count_star, is_log_table, log_row_types, plan_counts_the_rows_in_range,
    rows_in_range, scanned_columns,
};
use super::super::time_range::TimeRange;
use super::count_on_all_workers::count_on_all_workers;
#[cfg(verus_only)]
use super::count_on_all_workers::{are_partial_counts_of, received_counts_are_right};
#[cfg(verus_only)]
use super::count_services::{PartialCounts, rows_counted};
#[cfg(verus_only)]
use super::pivot_plan::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use super::show_top_services::Page;
#[cfg(verus_only)]
use super::show_top_services::{
    ShowTopServices, no_rows_have_no_top_services, shows_top_services, top_services,
};
use crate::examples::top_services::show_top_services::ShowTopServicesFactory;
#[cfg(verus_only)]
use crate::examples::top_services::show_top_services::show_top_services_is_proved;
#[cfg(verus_only)]
use crate::facts::arrivals::each_item_is_in_a_list;
#[cfg(verus_only)]
use crate::facts::group_bags::no_rows_have_no_groups;
#[cfg(verus_only)]
use crate::facts::row_bags::{fewer_items_have_fewer_rows, rows_of_items};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::pick_columns;
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{
    Chain, Channels, WorkerIdOutputSpec, arrives_at_its_worker, definitions_of, operator_can_send,
    operators_can_send, worker_count,
};
use crate::pipeline::column_value::Microseconds;
#[cfg(verus_only)]
use crate::pipeline::column_value::{ColumnValue, is_null_or};
#[cfg(verus_only)]
use crate::pipeline::operator::{OperatorDefinition, Taken, all_rows, builds};
#[cfg(not(verus_only))]
use crate::proved_plan::ProvedPlan;
#[cfg(verus_only)]
use crate::query::{arrive_in_order, rows_of_tables};
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
#[cfg(verus_only)]
use crate::sql::aggregate::aggregate;
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::order::{Answers, take_rows};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, return_to_worker_mpsc};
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

/// Whether the client gets one of `answers`.
pub open spec fn is_an_answer(sent: Seq<Seq<RecordBatch>>, answers: Answers) -> bool {
    exists|output: Seq<Row>| #[trigger] arrive_in_order(sent, output) && answers(output)
}

/// What the last operator of each worker does. Only the first worker gets any counts.
spec fn showing(
    page: Page,
    worker_count: nat,
) -> Seq<OperatorDefinition<PartialCounts, RecordBatch>> {
    Seq::new(worker_count, |w: int| shows_top_services(page))
}

proof fn the_first_worker_sends_the_answer(
    rows: Rows,
    page: Page,
    counts: Seq<Seq<PartialCounts>>,
    received: Seq<Seq<PartialCounts>>,
    answer: Seq<Seq<RecordBatch>>,
)
    requires
        counts.len() > 0,
        are_partial_counts_of(counts, rows, 1, true),
        arrives_at_its_worker(counts, received, true),
        operators_can_send(showing(page, counts.len()), received, answer, true),
    ensures
        is_an_answer(answer, top_services(rows, page)),
{
    let all = counts.flatten_alt();
    assert forall|i: int| 0 <= i < all.len() implies (#[trigger] all[i]).worker() == 0 by {
        each_item_is_in_a_list(counts, i);
    }
    assert(received[0].to_multiset() =~= all.to_multiset());
    fewer_items_have_fewer_rows(received[0], all, rows_counted());
    fewer_items_have_fewer_rows(all, received[0], rows_counted());
    assert(rows_of_items(received[0], rows_counted()) =~= rows);
    let definitions = showing(page, counts.len());
    assert(operator_can_send(definitions[0], received[0], answer[0], true));
    assert forall|other: int| 0 <= other < answer.len() && other != 0 implies all_rows(
        #[trigger] answer[other],
    ).len() == 0 by {
        assert(operator_can_send(definitions[other], received[other], answer[other], true));
        assert(received[other].len() == 0) by {
            if received[other].len() > 0 {
                let item = received[other][0];
                assert(received[other].to_multiset().count(item) > 0);
                assert(all.to_multiset().contains(item));
                assert(all[all.index_of(item)] == item);
            }
        }
        assert(rows_of_items(received[other], rows_counted()) == Multiset::<Row>::empty());
        no_rows_have_no_groups(by_service(), count_star());
        assert(aggregate(Multiset::empty(), by_service(), count_star()).len() == 0);
    }
    assert(arrive_in_order(answer, all_rows(answer[0])));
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
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let table = &tables[0];
    let ghost row_groups = table.rows_by_row_group();
    let start = constants.read_column::<Microseconds>(0).read(0).unwrap();
    let end = constants.read_column::<Microseconds>(1).read(0).unwrap();
    let range = TimeRange { start, end };
    let row_count = constants.read_column::<i64>(2).read(0).unwrap();
    let skipped = constants.read_column::<i64>(3).read(0).unwrap();
    assert(constants.rows()[0][2] == Value::Integer(row_count as int));
    assert(constants.rows()[0][3] == Value::Integer(skipped as int));
    let page = Page { row_count: row_count as u64, skipped: skipped as u64 };
    let ghost rows = rows_in_range(row_groups, range);
    proof {
        assert forall|row_group: int, i: int|
            0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len() implies {
            &&& (#[trigger] row_groups[row_group][i]).len() == 3
            &&& is_null_or::<Microseconds>(row_groups[row_group][i], 2)
            &&& is_null_or::<&[u8]>(row_groups[row_group][i], 1)
        } by {
            assert(accepts_row(0, row_groups[row_group][i]));
        }
        plan_counts_the_rows_in_range(row_groups, range);
        assert(accepts_table_types(0, table.column_types()));
        assert(pick_columns(table.column_types(), scanned_columns()) =~= log_row_types());
    }
    let worker_count = dispatcher.worker_count();
    let counts = count_on_all_workers(dispatcher, table, range, 1);
    let ghost definitions = showing(page, worker_count as nat);
    let mut shown: Vec<ShowTopServicesFactory> = Vec::new();
    for worker in 0..worker_count
        invariant
            shown.len() == worker,
            definitions == showing(page, worker_count as nat),
            forall|w: int|
                0 <= w < shown.len() ==> builds(#[trigger] shown[w], definitions[w]),
    {
        shown.push(ShowTopServicesFactory { page });
    }
    let channels = return_to_worker_mpsc(counts.dispatcher().worker_count());
    proof {
        assert forall|
            sent: Seq<Seq<PartialCounts>>,
            received: Seq<Seq<PartialCounts>>,
            w: int,
            i: int,
        |
            sent.len() == worker_count && counts.can_send(sent, false)
                && #[trigger] channels.can_deliver(sent, received, false) && 0 <= w
                < received.len() && 0 <= i < received[w].len() implies (definitions[w].accepts)(
                    received[w].take(i),
                    #[trigger] received[w][i],
                ) by {
            assert(arrives_at_its_worker(sent, received, false));
            received_counts_are_right(sent, received, rows, 1, w, i);
        }
    }
    proof {
        show_top_services_is_proved();
        assert(definitions_of(shown@) =~= definitions);
    }
    let answer = counts.chain(channels, shown).boxed();
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(
            sent,
            plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
        ) by {
            let (counted, received) = choose|
                counted: Seq<Seq<PartialCounts>>,
                received: Seq<Seq<PartialCounts>>,
            |
                {
                    &&& counted.len() == worker_count
                    &&& #[trigger] counts.can_send(counted, true)
                    &&& #[trigger] channels.can_deliver(counted, received, true)
                    &&& operators_can_send(definitions, received, sent, true)
                };
            assert(arrives_at_its_worker(counted, received, true));
            the_first_worker_sends_the_answer(rows, page, counted, received, sent);
        }
    }
    answer
}

} // verus!
