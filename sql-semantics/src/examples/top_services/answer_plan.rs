//! The chain that runs in place of the plan in `pivot_plan`.

#[cfg(verus_only)]
use super::super::log_counts::log_rows::{
    log_row_types, plan_counts_the_rows_in_range, rows_in_range, scanned_columns,
};
use super::super::time_range::TimeRange;
#[cfg(verus_only)]
use super::count_on_all_workers::are_partial_counts_of;
use super::count_on_all_workers::count_on_all_workers;
#[cfg(verus_only)]
use super::count_services::{PartialCounts, rows_counted};
#[cfg(verus_only)]
use super::pivot_plan::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use super::show_top_services::Page;
#[cfg(verus_only)]
use super::show_top_services::{shows_top_services, top_services};
use crate::examples::top_services::show_top_services::ShowTopServicesFactory;
#[cfg(verus_only)]
use crate::examples::top_services::show_top_services::show_top_services_is_proved;
#[cfg(verus_only)]
use crate::facts::arrivals::each_item_is_in_a_list;
#[cfg(verus_only)]
use crate::facts::merged_lists::merged_items_are_those_of_all_lists;
#[cfg(verus_only)]
use crate::facts::row_bags::{fewer_items_have_fewer_rows, rows_of_items};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::pick_columns;
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, one_worker_can_send, operator_can_send, worker_count};
#[cfg(verus_only)]
use crate::pipeline::channels::is_merged_from;
use crate::pipeline::column_value::Microseconds;
#[cfg(verus_only)]
use crate::pipeline::column_value::{ColumnValue, is_null_or};
#[cfg(verus_only)]
use crate::pipeline::operator::all_rows;
#[cfg(not(verus_only))]
use crate::proved_plan::ProvedPlan;
#[cfg(verus_only)]
use crate::query::{arrive_in_order, is_an_answer, rows_of_tables};
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::value::{Rows, Value};
use arrow_array::RecordBatch;
use dispatch::DataFlowDispatcher;
use parquet_engine::ParquetTable;
use std::sync::Arc;
use vstd::prelude::*;

#[cfg(not(verus_only))]
pub const PROVED_PLAN: ProvedPlan = ProvedPlan {
    output_definition: include_str!("pivot_plan.rs"),
    create_chain: answer_plan,
};

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The worker that gets all counts sends the answer, and the others send nothing.
proof fn one_worker_sends_the_answer(
    rows: Rows,
    page: Page,
    worker: int,
    counts: Seq<Seq<PartialCounts>>,
    answer: Seq<Seq<RecordBatch>>,
)
    requires
        are_partial_counts_of(counts, rows, 1, true),
        one_worker_can_send(shows_top_services(page), worker, counts, answer, true),
    ensures
        is_an_answer(answer, top_services(rows, page)),
{
    let definition = shows_top_services(page);
    let (received, sources) = choose|received: Seq<PartialCounts>, sources: Seq<int>|
        {
            &&& #[trigger] is_merged_from(received, counts, sources, true)
            &&& operator_can_send(definition, received, answer[worker], true)
        };
    let all = counts.flatten_alt();
    merged_items_are_those_of_all_lists(received, counts, sources, true);
    fewer_items_have_fewer_rows(received, all, rows_counted());
    fewer_items_have_fewer_rows(all, received, rows_counted());
    assert(rows_of_items(received, rows_counted()) =~= rows);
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
    let worker = dispatcher.next_worker();
    proof {
        show_top_services_is_proved();
        assert forall|
            sent: Seq<Seq<PartialCounts>>,
            received: Seq<PartialCounts>,
            sources: Seq<int>,
            i: int,
        |
            {
                &&& sent.len() == worker_count
                &&& counts.can_send(sent, false)
                &&& #[trigger] is_merged_from(received, sent, sources, false)
                &&& 0 <= i < received.len()
            } implies (shows_top_services(page).accepts)(
            received.take(i),
            #[trigger] received[i],
        ) by {
            merged_items_are_those_of_all_lists(received, sent, sources, false);
            let all = sent.flatten_alt();
            assert(received.to_multiset().count(received[i]) > 0);
            assert(all.to_multiset().contains(received[i]));
            each_item_is_in_a_list(sent, all.index_of(received[i]));
        }
    }
    let answer = counts.chain_on_single_worker(worker, ShowTopServicesFactory { page }).boxed();
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(
            sent,
            plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
        ) by {
            let counted = choose|counted: Seq<Seq<PartialCounts>>|
                {
                    &&& counted.len() == sent.len() == worker_count
                    &&& #[trigger] counts.can_send(counted, true)
                    &&& one_worker_can_send(
                        shows_top_services(page),
                        worker as int,
                        counted,
                        sent,
                        true,
                    )
                };
            one_worker_sends_the_answer(rows, page, worker as int, counted, sent);
        }
    }
    answer
}

} // verus!
