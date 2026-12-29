//! The chain that runs in place of the plan.

mod chains;
mod count_visits;
mod key_counts;
mod keys;
mod page_column_rows;
mod page_differences;
mod page_key_rows;
mod page_level_counts;
mod page_levels;
mod page_prune_row_groups;
mod page_ranges;
mod page_runs;
mod page_select_rows;
mod page_sparse_keys;
mod selected_sales;
mod send_count;
mod totals;
mod united;
mod unused_level_counts;
mod visits;

use self::chains::{
    add_count_of_no_sales, are_partial_counts_of, count_on_all_workers, keep_keys_on_all_workers,
    unite_keys,
};
use self::count_visits::{HOUSEHOLDS, PartialCount, STORES, TIMES, rows_counted, sale_types};
use self::keys::{KeyFilter, copy_bytes};
use self::selected_sales::{is_sale, sale_selection, select_sales, selected_sales_count_for_all};
use self::send_count::{Page, SendCountFactory, page_of_sales, send_count_is_proved, sends_count};
use self::totals::total;
use self::united::{find_item_of_united_chains, same_items_have_the_same_rows};
use self::visits::{
    JoinedRows, household_conditions, plan_counts_the_visits, store_conditions,
    the_count_is_on_its_page, time_conditions, weight_of_sale,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::DataFlowDispatcher;
use parquet_engine::ParquetTable;
use sql_semantics::examples::scan_table::{
    a_scan_is_a_projection, rows_with_columns, scanned_rows_are_from_the_table,
};
use sql_semantics::facts::arrivals::{a_list_is_part_of_all, each_item_is_in_a_list};
use sql_semantics::facts::merged_lists::merged_items_are_those_of_all_lists;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, one_worker_can_send, operator_can_send};
use sql_semantics::pipeline::channels::is_merged_from;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator::all_rows;
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::{filter, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The worker that gets all counts sends the answer, and the others send nothing.
proof fn one_worker_sends_the_answer(
    sales: Rows,
    joined: JoinedRows,
    page: Page,
    worker: int,
    counts: Seq<Seq<PartialCount>>,
    answer: Seq<Seq<RecordBatch>>,
)
    requires
        are_partial_counts_of(counts, joined, sales, true),
        one_worker_can_send(sends_count(joined, page), worker, counts, answer, true),
    ensures
        arrive_in_order(answer, page_of_sales(sales, joined, page)),
{
    let definition = sends_count(joined, page);
    let (received, sources) = choose|received: Seq<PartialCount>, sources: Seq<int>|
        {
            &&& #[trigger] is_merged_from(received, counts, sources, true)
            &&& operator_can_send(definition, received, answer[worker], true)
        };
    merged_items_are_those_of_all_lists(received, counts, sources, true);
    same_items_have_the_same_rows(received, counts.flatten_alt(), rows_counted());
    assert forall|other: int| 0 <= other < answer.len() && other != worker implies all_rows(
        #[trigger] answer[other],
    ).len() == 0 by {
        assert(answer[other] =~= Seq::empty());
        assert(all_rows(Seq::<RecordBatch>::empty()) =~= Seq::empty());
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
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost arguments = constants.rows()[0];
    let visit_hour = constants.read_column::<i32>(0).read(0);
    let first_minute = constants.read_column::<i32>(1).read(0);
    let dependent_count = constants.read_column::<i32>(2).read(0);
    let store_names = constants.read_column::<&[u8]>(3);
    let store_name = match store_names.read(0) {
        Some(name) => Some(copy_bytes(name)),
        None => None,
    };
    let row_count = constants.read_column::<i64>(4).read(0).unwrap();
    let skipped = constants.read_column::<i64>(5).read(0).unwrap();
    let page = Page { row_count, skipped };
    let store_filter = KeyFilter::Text(store_name);
    let household_filter = KeyFilter::Number(dependent_count);
    let time_filter = KeyFilter::NumberAndAtLeast(visit_hour, first_minute);

    let ghost store_columns = seq![0usize, 5];
    let ghost household_columns = seq![0usize, 3];
    let ghost time_columns = seq![0usize, 3, 4];
    let ghost sale_columns = seq![1usize, 5, 7];
    let ghost joined = JoinedRows {
        households: filter(
            rows_with_columns(tables[2].rows_by_row_group(), household_columns),
            household_conditions(arguments[2]),
        ),
        times: filter(
            rows_with_columns(tables[3].rows_by_row_group(), time_columns),
            time_conditions(arguments[0], arguments[1]),
        ),
        stores: filter(
            rows_with_columns(tables[0].rows_by_row_group(), store_columns),
            store_conditions(arguments[3]),
        ),
    };
    let ghost sales = rows_with_columns(tables[1].rows_by_row_group(), sale_columns);
    let ghost selection = sale_selection(&*tables[1], sale_columns, joined);
    let ghost selected_sales = selection.selected_of(sales);
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(pick_columns(tables[0].column_types(), store_columns)
            =~= store_filter.column_types());
        assert(pick_columns(tables[2].column_types(), household_columns)
            =~= household_filter.column_types());
        assert(pick_columns(tables[3].column_types(), time_columns)
            =~= time_filter.column_types());
        assert(pick_columns(tables[1].column_types(), sale_columns) =~= sale_types());
        assert(store_filter.conditions() == store_conditions(arguments[3]));
        assert(household_filter.conditions() == household_conditions(arguments[2]));
        assert(time_filter.conditions() == time_conditions(arguments[0], arguments[1]));
    }
    // The keys are read twice: once for the scan of the sales, which only needs to know which
    // keys are joined, and once for the count, which needs to know how often.
    let columns = vec![0, 5];
    assert(columns@ =~= store_columns);
    let stores = keep_keys_on_all_workers(
        dispatcher,
        &tables[0],
        columns,
        STORES,
        store_filter.copy(),
    );
    let columns = vec![0, 3];
    assert(columns@ =~= household_columns);
    let households = keep_keys_on_all_workers(
        dispatcher,
        &tables[2],
        columns,
        HOUSEHOLDS,
        household_filter.copy(),
    );
    let columns = vec![0, 3, 4];
    assert(columns@ =~= time_columns);
    let times = keep_keys_on_all_workers(
        dispatcher,
        &tables[3],
        columns,
        TIMES,
        time_filter.copy(),
    );
    let keys_to_select = unite_keys(stores, households, times, Ghost(joined));
    let columns = vec![1, 5, 7];
    assert(columns@ =~= sale_columns);
    let selected = select_sales(dispatcher, &tables[1], columns, keys_to_select, Ghost(joined));

    let columns = vec![0, 5];
    assert(columns@ =~= store_columns);
    let stores = keep_keys_on_all_workers(dispatcher, &tables[0], columns, STORES, store_filter);
    let columns = vec![0, 3];
    assert(columns@ =~= household_columns);
    let households = keep_keys_on_all_workers(
        dispatcher,
        &tables[2],
        columns,
        HOUSEHOLDS,
        household_filter,
    );
    let columns = vec![0, 3, 4];
    assert(columns@ =~= time_columns);
    let times = keep_keys_on_all_workers(dispatcher, &tables[3], columns, TIMES, time_filter);
    let keys = unite_keys(stores, households, times, Ghost(joined));
    let counts = count_on_all_workers(selected, keys, Ghost(joined), Ghost(selected_sales));
    let all_counts = add_count_of_no_sales(
        dispatcher,
        counts,
        Ghost(joined),
        Ghost(selected_sales),
    );
    let worker_count = dispatcher.worker_count();
    let worker = dispatcher.next_worker();
    proof {
        send_count_is_proved();
        assert forall|
            sent: Seq<Seq<PartialCount>>,
            received: Seq<PartialCount>,
            sources: Seq<int>,
            i: int,
        |
            {
                &&& sent.len() == worker_count
                &&& all_counts.can_send(sent, false)
                &&& #[trigger] is_merged_from(received, sent, sources, false)
                &&& 0 <= i < received.len()
            } implies (sends_count(joined, page).accepts)(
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
    let answer = all_counts.chain_on_single_worker(
        worker,
        SendCountFactory { joined: Ghost(joined), page },
    ).boxed();
    proof {
        let table_rows = rows_of_tables(tables@);
        a_scan_is_a_projection(tables[0].rows_by_row_group(), store_columns);
        a_scan_is_a_projection(tables[1].rows_by_row_group(), sale_columns);
        a_scan_is_a_projection(tables[2].rows_by_row_group(), household_columns);
        a_scan_is_a_projection(tables[3].rows_by_row_group(), time_columns);
        assert(read_columns(store_columns) =~= seq![Expression::Column(0), Expression::Column(5)]);
        assert(read_columns(household_columns) =~= seq![
            Expression::Column(0),
            Expression::Column(3),
        ]);
        assert(read_columns(time_columns) =~= seq![
            Expression::Column(0),
            Expression::Column(3),
            Expression::Column(4),
        ]);
        assert(read_columns(sale_columns) =~= seq![
            Expression::Column(1),
            Expression::Column(5),
            Expression::Column(7),
        ]);
        plan_counts_the_visits(table_rows, arguments, functions@, sales, joined);
        assert forall|sale: Row| #[trigger] sales.count(sale) > 0 implies is_sale(sale) by {
            let table = tables[1].rows_by_row_group();
            scanned_rows_are_from_the_table(table, sale_columns, sale);
            let (row_group, i) = choose|row_group: int, i: int|
                0 <= row_group < table.len() && 0 <= i < table[row_group].len() && sale
                    == pick_columns(#[trigger] table[row_group][i], sale_columns);
            assert(accepts_row(1, tables[1].rows_by_row_group()[row_group][i]));
        }
        selected_sales_count_for_all(selection, joined, sales);
        assert(page_of_sales(selected_sales, joined, page) == page_of_sales(sales, joined, page));
        let count = total(sales, weight_of_sale(joined));
        the_count_is_on_its_page(count, row_count as int, skipped as int);
        assert(arguments[4] == Value::Integer(row_count as int));
        assert(arguments[5] == Value::Integer(skipped as int));
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(
            sent,
            plan_answers(table_rows, arguments, functions@),
        ) by {
            let counted = choose|counted: Seq<Seq<PartialCount>>|
                {
                    &&& counted.len() == sent.len() == worker_count
                    &&& #[trigger] all_counts.can_send(counted, true)
                    &&& one_worker_can_send(
                        sends_count(joined, page),
                        worker as int,
                        counted,
                        sent,
                        true,
                    )
                };
            one_worker_sends_the_answer(
                selected_sales,
                joined,
                page,
                worker as int,
                counted,
                sent,
            );
            let output = page_of_sales(sales, joined, page);
            assert(arrive_in_order(sent, output));
            assert(plan_answers(table_rows, arguments, functions@)(output));
        }
    }
    answer
}

} // verus!
