//! The chain that runs in place of the plan. The low revenues are found by operators of this
//! function, which do not build a table of groups: see `low_revenue_chain`. pivot's own
//! operators then do what is left, which is small: the two joins that look up the store and
//! the item of each low revenue, and the sort.

mod chain_facts;
mod kit_join;
mod kit_order;
mod kit_pick;
mod kit_rows;
mod kit_scan;
mod low_revenue_chain;
mod month_lookup;
mod pick_low_revenues;
mod plan_parts;
mod price_chunks;
mod price_sums;
mod revenue_parts;
mod row_lists;
mod scan_sales;
mod send_prices;
mod sold_rows;
mod store_revenues;
mod stored_sales;
mod waiting_sums;

use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scan::scan_rows;
use self::low_revenue_chain::send_low_revenues;
use self::pick_low_revenues::low_revenue_types;
use self::plan_parts::{
    answer_columns, answers_of, is_item_of_revenue, is_store_of_revenue, item_columns,
    item_with_revenue, low_revenues_of_plan, order_of_answer, revenues_of_items,
    revenues_of_stores, shown_columns, shown_revenues, store_columns, store_with_revenue,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::pipeline::column_value::ColumnValue;
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::{project, read_columns};
use sql_semantics::sql::order::{limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is what it makes of the low revenues.
proof fn plan_shows_the_low_revenues(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == answers_of(
            low_revenues_of_plan(tables, constants),
            tables,
            constants,
        ),
{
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
        tables[4] == tables[2],
        tables[5] == tables[3],
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost given = constants.rows()[0];
    let ghost all_tables = rows_of_tables(tables@);
    let ghost low_rows = low_revenues_of_plan(all_tables, given);
    let row_count = constants.read_column::<i64>(4).read(0).unwrap();
    let offset = constants.read_column::<i64>(5).read(0).unwrap();
    assert(given[4] == Value::Integer(row_count as int));
    assert(given[5] == Value::Integer(offset as int));
    let (row_count, offset) = (row_count as usize, offset as usize);
    proof {
        plan_shows_the_low_revenues(all_tables, given, functions@);
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let low_types = vec![Type::Int32, Type::Decimal { precision: 38, scale: 2 }, Type::Int32];
    let store_types = vec![Type::Int32, Type::Utf8];
    let item_types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
    ];
    let of_store_types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let of_item_types = vec![
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    let shown_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
    ];

    // The low revenues: the item, the revenue and the store of each.
    let low = send_low_revenues(dispatcher, constants, tables);
    assert(low_types@ =~= low_revenue_types());
    assert(sends_exactly(low, low_rows, low_types@));

    // Each of them with the name of its store.
    let columns = vec![0, 5];
    proof {
        assert(read_columns(columns@) =~= store_columns());
        assert(pick_columns(tables[1].column_types(), columns@) =~= store_types@);
    }
    let stores = scan_rows(dispatcher, &tables[1], columns);
    let ghost store_rows = project(all_tables[1], store_columns());
    assert(sends_exactly(stores, store_rows, store_types@));
    let (keys, keys_of_low) = (vec![0], vec![2]);
    let (kept, kept_of_low) = (vec![0, 1], vec![0, 1]);
    proof {
        assert(equal_columns(keys@, 2, keys_of_low@) =~= is_store_of_revenue());
        assert(joined_columns(kept@, 2, kept_of_low@) =~= store_with_revenue());
        assert(pick_columns(store_types@, kept@) + pick_columns(low_types@, kept_of_low@)
            =~= of_store_types@);
    }
    let of_stores = join_on_equal_columns(
        stores,
        low,
        (&store_types, &low_types),
        (keys, keys_of_low),
        (kept, kept_of_low),
    );
    let ghost of_store_rows = revenues_of_stores(all_tables[1], low_rows);
    assert(sends_exactly(of_stores, of_store_rows, of_store_types@));

    // Each of those with what is shown of its item.
    let columns = vec![0, 4, 5, 6, 8];
    proof {
        assert(read_columns(columns@) =~= item_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= item_types@);
    }
    let items = scan_rows(dispatcher, &tables[0], columns);
    let ghost item_rows = project(all_tables[0], item_columns());
    assert(sends_exactly(items, item_rows, item_types@));
    let (keys, keys_of_revenue) = (vec![0], vec![2]);
    let (kept, kept_of_revenue) = (vec![1, 2, 3, 4], vec![0, 1, 2, 3]);
    proof {
        assert(equal_columns(keys@, 5, keys_of_revenue@) =~= is_item_of_revenue());
        assert(joined_columns(kept@, 5, kept_of_revenue@) =~= item_with_revenue());
        assert(pick_columns(item_types@, kept@) + pick_columns(of_store_types@, kept_of_revenue@)
            =~= of_item_types@);
    }
    let of_items = join_on_equal_columns(
        items,
        of_stores,
        (&item_types, &of_store_types),
        (keys, keys_of_revenue),
        (kept, kept_of_revenue),
    );
    let ghost of_item_rows = revenues_of_items(all_tables[0], of_store_rows);
    assert(sends_exactly(of_items, of_item_rows, of_item_types@));

    // In the order of the answer, and only the rows that are asked for.
    let picked = vec![5, 0, 7, 1, 2, 3, 4, 6];
    proof {
        assert(read_columns(picked@) =~= shown_columns());
        assert(pick_columns(of_item_types@, picked@) =~= shown_types@);
    }
    let shown = pick_columns_of(of_items, picked, Ghost(of_item_types@));
    let ghost shown_rows = shown_revenues(low_rows, all_tables);
    assert(sends_exactly(shown, shown_rows, shown_types@));
    let order = vec![
        OrderBy::new(0, false, true),
        OrderBy::new(1, false, true),
        OrderBy::new(6, false, true),
        OrderBy::new(7, false, true),
    ];
    assert(sort_keys(order@) =~= order_of_answer());
    let sorted = sort_and_limit_rows(shown, order, row_count, offset, Ghost(shown_types@));
    let ghost sorted_answers = limit(sort(shown_rows, order_of_answer()), given[4], given[5]);
    assert(sends_in_order(sorted, sorted_answers, shown_types@));
    let picked = vec![0, 1, 2, 3, 4, 5];
    proof {
        assert(read_columns(picked@) =~= answer_columns());
    }
    let ghost answer_types = pick_columns(shown_types@, picked@);
    let ordered = pick_columns_of(sorted, picked, Ghost(shown_types@));
    let ghost answers = project_in_order(sorted_answers, answer_columns());
    assert(sends_in_order(ordered, answers, answer_types));
    assert(answers == answers_of(low_rows, all_tables, given));
    return_in_order(ordered, Ghost(answers), Ghost(answer_types))
}

} // verus!
