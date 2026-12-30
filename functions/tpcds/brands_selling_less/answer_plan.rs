//! The chain that runs in place of the plan.

mod answer_columns;
mod answers;
mod brand_chain;
mod chain_lists;
mod chunk_chains;
mod chunk_rows;
mod compact_key_table;
mod date_bounds;
mod detail_sums;
mod details;
mod entries;
mod hashes;
mod item_owners;
mod key_table;
mod kind_details;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_expression;
mod kit_filter;
mod kit_join;
mod kit_join_order;
mod kit_join_sides;
mod kit_joined_keys;
mod kit_lost_rows;
mod kit_order;
mod kit_pick;
mod kit_rows;
mod kit_scalar;
mod kit_scan;
mod kit_value;
mod page_column_rows;
mod page_differences;
mod page_key_chains;
mod page_key_rows;
mod page_key_tables;
mod page_level_counts;
mod page_levels;
mod page_prune_row_groups;
mod page_ranges;
mod page_requested_ranges;
mod page_runs;
mod page_select_for_plan;
mod page_select_requested;
mod page_select_rows;
mod page_sparse_keys;
mod plan_parts;
mod plan_tables;
mod plan_values;
mod read_rows;
mod returned;
mod routed_rows;
mod row_sets;
mod sale_details;
mod scan_sales;
mod scanned_rows;
mod select_wanted;
mod send_entries;
mod slot_lists;
mod slot_table;
mod sort_numbers;
mod sources;
mod sum_details;
mod sum_sales;
mod tables;
mod wanted;
mod write_answers;
mod year_flags;

use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use answer_columns::answer_types;
use arrow_array::RecordBatch;
use brand_chain::{are_tables_of_plan, send_compared_rows};
use dispatch::{DataFlowDispatcher, OrderBy};
use kit_order::{sort_and_limit_rows, sort_keys};
use kit_pick::pick_columns_of;
use kit_rows::{return_in_order, sends_exactly, sends_in_order};
use kit_value::read_count_constant;
use parquet_engine::ParquetTable;
use plan_parts::{answers_of, compared_rows, order_of_answer, plan_is_its_parts, ten_columns};
use plan_tables::accepts_all;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain};
use sql_semantics::query::{is_an_answer, rows_of_tables};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::read_columns;
use sql_semantics::sql::order::{limit, project_in_order, sort};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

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
        tables[5] == tables[1],
        tables[6] == tables[2],
        tables[9] == tables[1],
        tables[10] == tables[2],
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost given = constants.rows()[0];
    let ghost all_tables = rows_of_tables(tables@);
    let ghost compared_rows = compared_rows(all_tables, given);
    proof {
        plan_is_its_parts(all_tables, given, functions@);
        assert forall|t: int| 0 <= t < 12 implies accepts_all(
            t,
            (#[trigger] tables@[t]).rows_by_row_group(),
        ) by {
            let table = tables@[t].rows_by_row_group();
            assert forall|row_group: int, i: int|
                0 <= row_group < table.len() && 0 <= i < table[row_group].len() implies accepts_row(
                t,
                #[trigger] table[row_group][i],
            ) by {
                assert(accepts_row(t, tables[t].rows_by_row_group()[row_group][i]));
            }
        }
        assert(are_tables_of_plan(tables@));
    }
    let compared = send_compared_rows(dispatcher, constants, tables);
    let row_count = read_count_constant(constants, 11);
    let offset = read_count_constant(constants, 12);
    let order = vec![OrderBy::new(8, false, false), OrderBy::new(9, false, false)];
    assert(sort_keys(order@) =~= order_of_answer());
    let sorted = sort_and_limit_rows(compared, order, row_count, offset, Ghost(answer_types()));
    let ghost sorted_answers = limit(sort(compared_rows, order_of_answer()), given[11], given[12]);
    assert(sends_in_order(sorted, sorted_answers, answer_types()));
    let picked = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    proof {
        assert(read_columns(picked@) =~= ten_columns());
    }
    let ghost picked_types = pick_columns(answer_types(), picked@);
    let ordered = pick_columns_of(sorted, picked, Ghost(answer_types()));
    let ghost answers = project_in_order(sorted_answers, ten_columns());
    assert(sends_in_order(ordered, answers, picked_types));
    assert(answers == answers_of(compared_rows, given));
    return_in_order(ordered, Ghost(answers), Ghost(picked_types))
}

} // verus!
