//! The chain that runs in place of the plan. The answer is in the order of the short name of
//! the warehouse, and a warehouse without a name comes first. So the plan is first run for the
//! warehouses without a name, and the scan of the sales only decodes their sales. If that gives
//! as many groups as the query returns, no other warehouse is in the answer
//! (`delays_of_warehouses.rs`). If it gives fewer, the plan is run for all warehouses.
//!
//! `count_groups.rs` is the chain that finds the groups for some of the sales.

mod column_values;
mod count_delays;
mod count_groups;
mod delay_cases;
mod delay_counts;
mod delay_rows;
mod delays_of_warehouses;
mod fallback_gate;
mod group_lost_rows;
mod key_groups;
mod keyed_rows;
mod kit_bound;
mod kit_call;
mod kit_compute;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_expression;
mod kit_fail;
mod kit_filter;
mod kit_group;
mod kit_group_keys;
mod kit_join;
mod kit_join_conditions;
mod kit_join_kinds;
mod kit_join_order;
mod kit_join_sides;
mod kit_joined_keys;
mod kit_lost_rows;
mod kit_order;
mod kit_pick;
mod kit_rows;
mod kit_scalar;
mod kit_scan;
mod kit_share;
mod kit_union;
mod kit_value;
mod lookups;
mod lost_by_column;
mod merge_counts;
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
mod share_with_two;
mod tag_batches;

use self::column_values::{all_are_wide, all_have, projected_are_wide, projected_have};
use self::count_groups::{LookupChains, count_groups};
use self::delay_rows::{
    Query, are_sale_rows, dates_in_months, in_months, is_sale_row, sale_columns, sale_types,
};
use self::delays_of_warehouses::{
    dates_to_run_again, delay_order, eight_columns, first_groups, first_query, first_sales,
    groups_of_sales, has_no_third, has_values_of_tables, is_text_or_null, nameless, one_column,
    rows_to_sort, sales_shipped_on, sorted_rows_give_the_answer, two_columns,
};
use self::fallback_gate::{
    count_of, count_rows, create_gate, gate_for, let_through_gate, rows_through_gate, with_mark,
};
use self::kit_call::call_function;
use self::kit_distinct_keys::scanned_numbers_are_numbers;
use self::kit_expression::{arithmetic, column, compare, constant, expression_views, is_null};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::int32_numbers;
use self::kit_scan::scan_rows;
use self::kit_share::run_with_source;
use self::kit_union::unite_rows;
use self::kit_value::{ExecValue, read_count_constant, read_int32_constant};
use self::lookups::{
    CALL_CENTERS, DATES, LookupTables, SHIP_MODES, WAREHOUSES, query_of, table_types,
};
use self::merge_counts::delay_types;
use self::page_select_for_plan::select_rows_with_keys;
use self::share_with_two::share_with_two;
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::facts::projected_rows::{all_columns_are_the_row, projected_row_has_a_source};
use sql_semantics::facts::table_rows::each_row_is_in_a_row_group;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::pipeline::sort::can_be_sorted;
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{evaluate_each, filter, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The columns that are read of a warehouse: its name and its key.
spec fn warehouse_columns() -> Seq<usize> {
    seq![2, 0]
}

/// The columns that are read of a date: its month and its key.
spec fn date_columns() -> Seq<usize> {
    seq![3, 0]
}

/// The columns that are read of a ship mode: its key and its type.
spec fn ship_mode_columns() -> Seq<usize> {
    seq![0, 2]
}

/// The columns that are read of a call center: its key and its name.
spec fn call_center_columns() -> Seq<usize> {
    seq![0, 6]
}

/// What is read of the tables that the sales are looked up in.
spec fn tables_read(tables: Seq<Rows>) -> LookupTables {
    LookupTables {
        warehouses: project(tables[0], read_columns(warehouse_columns())),
        dates: project(tables[2], read_columns(date_columns())),
        ship_modes: project(tables[3], read_columns(ship_mode_columns())),
        call_centers: project(tables[4], read_columns(call_center_columns())),
    }
}

/// What is read of the sales.
spec fn sales_read(tables: Seq<Rows>) -> Rows {
    project(tables[1], read_columns(sale_columns()))
}

/// The query for all warehouses.
spec fn whole_query(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>) -> Query {
    query_of(tables_read(tables), constants, functions[0])
}

/// The plan sorts the groups of all sales.
proof fn plan_sorts_the_groups(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == limit(
            sort(
                groups_of_sales(whole_query(tables, constants, functions), sales_read(tables)),
                delay_order(),
            ),
            constants[20],
            constants[21],
        ),
{
    let query = whole_query(tables, constants, functions);
    assert(read_columns(warehouse_columns()) =~= seq![
        Expression::Column(2),
        Expression::Column(0),
    ]);
    assert(read_columns(date_columns()) =~= seq![Expression::Column(3), Expression::Column(0)]);
    assert(read_columns(ship_mode_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(2),
    ]);
    assert(read_columns(call_center_columns()) =~= seq![
        Expression::Column(0),
        Expression::Column(6),
    ]);
    assert(read_columns(sale_columns()) =~= seq![
        Expression::Column(2),
        Expression::Column(14),
        Expression::Column(13),
        Expression::Column(11),
        Expression::Column(0),
    ]);
    let groups = groups_of_sales(query, sales_read(tables));
    column_values::aggregated_are_wide(
        delay_rows::joined_delays(query, sales_read(tables)),
        delay_counts::group_columns(),
        delay_cases::sums_of_cases(constants),
    );
    assert forall|row: Row| #[trigger] groups.count(row) > 0 implies evaluate_each(
        eight_columns(),
        row,
    ) == row by {
        assert(evaluate_each(eight_columns(), row) =~= row);
    }
    all_columns_are_the_row(groups, eight_columns());
}

/// The tables have two columns each, and the names of ship modes and call centers are texts.
proof fn names_are_texts(tables: &[Arc<ParquetTable>])
    requires
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
    ensures
        ({
            let read = tables_read(rows_of_tables(tables@));
            &&& all_are_wide(read.warehouses, 2)
            &&& all_are_wide(read.ship_modes, 2)
            &&& all_have(read.ship_modes, 1, is_text_or_null())
            &&& all_are_wide(read.call_centers, 2)
            &&& all_have(read.call_centers, 1, is_text_or_null())
        }),
{
    let all = rows_of_tables(tables@);
    projected_are_wide(all[0], read_columns(warehouse_columns()));
    projected_are_wide(all[3], read_columns(ship_mode_columns()));
    projected_are_wide(all[4], read_columns(call_center_columns()));
    let has_type = |row: Row| row.len() == 6 && is_text_or_null()(row[2]);
    let row_groups = tables[3].rows_by_row_group();
    assert forall|row_group: int, i: int|
        0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len() implies has_type(
        #[trigger] row_groups[row_group][i],
    ) by {
        assert(accepts_row(3, tables[3].rows_by_row_group()[row_group][i]));
        assert(is_null_or::<&[u8]>(row_groups[row_group][i], 2));
    }
    each_row_is_in_a_row_group(row_groups, has_type);
    assert(all[3] == table_rows(row_groups));
    assert(all_have(all[3], 2, is_text_or_null()));
    projected_have(all[3], read_columns(ship_mode_columns()), 2, 1, is_text_or_null());
    let has_name = |row: Row| row.len() == 31 && is_text_or_null()(row[6]);
    let row_groups = tables[4].rows_by_row_group();
    assert forall|row_group: int, i: int|
        0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len() implies has_name(
        #[trigger] row_groups[row_group][i],
    ) by {
        assert(accepts_row(4, tables[4].rows_by_row_group()[row_group][i]));
        assert(is_null_or::<&[u8]>(row_groups[row_group][i], 6));
    }
    each_row_is_in_a_row_group(row_groups, has_name);
    assert(all[4] == table_rows(row_groups));
    assert(all_have(all[4], 6, is_text_or_null()));
    projected_have(all[4], read_columns(call_center_columns()), 6, 1, is_text_or_null());
}

/// The short names are texts or NULL.
proof fn short_names_are_texts(functions: Seq<PivotFunction>)
    requires
        accepts_functions(functions),
    ensures
        forall|name: Value| is_text_or_null()(#[trigger] functions[0].call(seq![name])),
{
    assert forall|name: Value| is_text_or_null()(#[trigger] functions[0].call(seq![name])) by {
        let result = functions[0].call(seq![name]);
        assert(is_null_or::<&[u8]>(seq![result], 0));
        assert(seq![result][0] == result);
    }
}

/// What is read of the tables has the values that the first run relies on.
proof fn read_rows_have_values(
    tables: &[Arc<ParquetTable>],
    constants: Row,
    functions: Seq<PivotFunction>,
)
    requires
        accepts_functions(functions),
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
        has_values_of_tables(
            whole_query(rows_of_tables(tables@), constants, functions),
            sales_read(rows_of_tables(tables@)),
        ),
{
    let all = rows_of_tables(tables@);
    let query = whole_query(all, constants, functions);
    let sales = sales_read(all);
    names_are_texts(tables);
    short_names_are_texts(functions);
    assert(accepts_table_types(0, tables[0].column_types()));
    assert(accepts_table_types(1, tables[1].column_types()));
    assert(accepts_table_types(2, tables[2].column_types()));
    assert(all[0] == table_rows(tables[0].rows_by_row_group()));
    assert(all[1] == table_rows(tables[1].rows_by_row_group()));
    assert(all[2] == table_rows(tables[2].rows_by_row_group()));
    assert forall|sale: Row| #[trigger] sales.count(sale) > 0 implies is_sale_row(sale) by {
        scanned_numbers_are_numbers(&*tables[1], sale_columns(), sale);
        assert forall|i: int| 0 <= i < 5 implies (#[trigger] sale[i]) is Integer || sale[i]
            == Value::Null by {
            assert(tables[1].column_types()[sale_columns()[i] as int] == Type::Int32);
            assert(is_null_or::<i32>(sale, i));
        }
    }
    assert forall|warehouse: Row| #[trigger] query.warehouses.count(warehouse)
        > 0 implies warehouse[1] is Integer || warehouse[1] == Value::Null by {
        scanned_numbers_are_numbers(&*tables[0], warehouse_columns(), warehouse);
        assert(tables[0].column_types()[warehouse_columns()[1] as int] == Type::Int32);
        assert(is_null_or::<i32>(warehouse, 1));
    }
    let dates = project(all[2], read_columns(date_columns()));
    let kept = filter(dates, in_months(constants));
    let key = seq![Expression::Column(1)];
    assert forall|date: Row| #[trigger] query.ship_dates.count(date) > 0 implies date.len() == 1
        && (date[0] is Integer || date[0] == Value::Null) by {
        projected_row_has_a_source(kept, key, date);
        let source = choose|source: Row| #[trigger]
            kept.count(source) > 0 && evaluate_each(key, source) == date;
        assert(dates.count(source) > 0);
        scanned_numbers_are_numbers(&*tables[2], date_columns(), source);
        assert(tables[2].column_types()[date_columns()[1] as int] == Type::Int32);
        assert(is_null_or::<i32>(source, 1));
        assert(date[0] == source[1]);
    }
}

/// Reads the tables that the sales are looked up in, with the warehouses that are given.
fn scan_lookup_tables(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    warehouses: RecordBatchOperatorSpec,
    Ghost(warehouse_rows): Ghost<Rows>,
) -> (chains: LookupChains)
    requires
        tables.len() == table_count(),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
        warehouses.worker_count() == worker_count(*dispatcher),
        sends_exactly(warehouses, warehouse_rows, table_types(WAREHOUSES as int)),
    ensures
        chains.send_tables(
            LookupTables { warehouses: warehouse_rows, ..tables_read(rows_of_tables(tables@)) },
            worker_count(*dispatcher),
        ),
{
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(pick_columns(tables[2].column_types(), date_columns()) =~= table_types(DATES as int));
        assert(pick_columns(tables[3].column_types(), ship_mode_columns()) =~= table_types(
            SHIP_MODES as int,
        ));
        assert(pick_columns(tables[4].column_types(), call_center_columns()) =~= table_types(
            CALL_CENTERS as int,
        ));
    }
    let columns = vec![3, 0];
    assert(columns@ =~= date_columns());
    let dates = scan_rows(dispatcher, &tables[2], columns);
    let columns = vec![0, 2];
    assert(columns@ =~= ship_mode_columns());
    let ship_modes = scan_rows(dispatcher, &tables[3], columns);
    let columns = vec![0, 6];
    assert(columns@ =~= call_center_columns());
    let call_centers = scan_rows(dispatcher, &tables[4], columns);
    LookupChains { warehouses, dates, ship_modes, call_centers }
}

/// Sends the key of each date in the months.
fn find_ship_dates(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    dates: &Arc<ParquetTable>,
) -> (keys: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        accepts_table_types(2, dates.column_types()),
    ensures
        keys.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            keys,
            dates_in_months(
                project(table_rows(dates.rows_by_row_group()), read_columns(date_columns())),
                constants.rows()[0],
            ),
            seq![Type::Int32],
        ),
{
    let ghost rows = project(table_rows(dates.rows_by_row_group()), read_columns(date_columns()));
    let columns = vec![3, 0];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(columns@ =~= date_columns());
        assert(pick_columns(dates.column_types(), columns@) =~= types@);
    }
    let scanned = scan_rows(dispatcher, dates, columns);
    assert(sends_exactly(scanned, rows, types@));
    let last_month = arithmetic(
        constant(read_int32_constant(constants, 0)),
        ArithmeticOperator::Add,
        constant(read_int32_constant(constants, 1)),
        int32_numbers(),
    );
    let conditions = vec![
        compare(
            column(0),
            CompareType::GreaterEqual,
            constant(read_int32_constant(constants, 0)),
        ),
        compare(column(0), CompareType::LessEqual, last_month),
    ];
    assert(expression_views(conditions@) =~= in_months(constants.rows()[0]));
    let kept = keep_rows(scanned, conditions, &types);
    assert(sends_exactly(kept, filter(rows, in_months(constants.rows()[0])), types@));
    let key = vec![1];
    proof {
        assert(read_columns(key@) =~= seq![Expression::Column(1)]);
        assert(pick_columns(types@, key@) =~= seq![Type::Int32]);
    }
    pick_columns_of(kept, key, Ghost(types@))
}

/// Keeps the warehouses whose short name is NULL.
fn keep_nameless(
    warehouses: RecordBatchOperatorSpec,
    shorten: &PivotFunction,
    Ghost(rows): Ghost<Rows>,
) -> (kept: RecordBatchOperatorSpec)
    requires
        sends_exactly(warehouses, rows, table_types(WAREHOUSES as int)),
        shorten.argument_types() == seq![Type::Utf8],
        shorten.result_type() == Type::Utf8,
    ensures
        kept.worker_count() == warehouses.worker_count(),
        sends_exactly(kept, nameless(rows, *shorten), table_types(WAREHOUSES as int)),
{
    let ghost types = table_types(WAREHOUSES as int);
    let arguments = vec![0];
    let named_types = vec![Type::Utf8, Type::Int32, Type::Utf8];
    proof {
        assert(arguments@ =~= seq![0usize]);
        assert(pick_columns(types, arguments@) =~= seq![Type::Utf8]);
        assert(types.push(shorten.result_type()) =~= named_types@);
    }
    let named = call_function(warehouses, shorten, arguments, Ghost(types));
    let ghost named_rows = project(rows, kit_call::columns_and_call(2, *shorten, seq![0usize]));
    assert(sends_exactly(named, named_rows, named_types@));
    let conditions = vec![is_null(column(2))];
    assert(expression_views(conditions@) =~= has_no_third());
    let kept = keep_rows(named, conditions, &named_types);
    assert(sends_exactly(kept, filter(named_rows, has_no_third()), named_types@));
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= two_columns());
        assert(pick_columns(named_types@, columns@) =~= types);
    }
    pick_columns_of(kept, columns, Ghost(named_types@))
}

/// The groups of the first run if there are enough, from the reader `counted` of how many they
/// are.
fn let_first_through(
    found: RecordBatchOperatorSpec,
    counted: RecordBatchOperatorSpec,
    least: usize,
    types: &Vec<Type>,
    Ghost(found_rows): Ghost<Rows>,
) -> (passed: RecordBatchOperatorSpec)
    requires
        counted.worker_count() == found.worker_count(),
        types@ == delay_types(),
        sends_exactly(found, found_rows, delay_types()),
        sends_exactly(counted, count_of(found_rows), seq![Type::Int64]),
        least <= i64::MAX,
    ensures
        passed.worker_count() == found.worker_count(),
        sends_exactly(
            passed,
            rows_through_gate(
                found_rows,
                eight_columns(),
                gate_for(found_rows, least as int, true),
            ),
            delay_types(),
        ),
{
    let gate = create_gate(counted, least, true, Ghost(count_of(found_rows)));
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        column(4),
        column(5),
        column(6),
        column(7),
        constant(ExecValue::Integer(0)),
    ];
    let kept = vec![0, 1, 2, 3, 4, 5, 6, 7];
    proof {
        assert(!types@.contains(Type::Variant));
        assert(read_columns(kept@) =~= eight_columns());
        assert(expression_views(outputs@) =~= with_mark(eight_columns()));
    }
    let_through_gate(
        found,
        gate,
        types,
        outputs,
        kept,
        Ghost(found_rows),
        Ghost(gate_for(found_rows, least as int, true)),
    )
}

/// All of `dates` if the first run has too few groups, and else none.
fn let_dates_through(
    dates: RecordBatchOperatorSpec,
    counted: RecordBatchOperatorSpec,
    least: usize,
    Ghost(date_rows): Ghost<Rows>,
    Ghost(found_rows): Ghost<Rows>,
) -> (passed: RecordBatchOperatorSpec)
    requires
        counted.worker_count() == dates.worker_count(),
        sends_exactly(dates, date_rows, seq![Type::Int32]),
        sends_exactly(counted, count_of(found_rows), seq![Type::Int64]),
        least <= i64::MAX,
    ensures
        passed.worker_count() == dates.worker_count(),
        sends_exactly(
            passed,
            rows_through_gate(date_rows, one_column(), gate_for(found_rows, least as int, false)),
            seq![Type::Int32],
        ),
{
    let gate = create_gate(counted, least, false, Ghost(count_of(found_rows)));
    let types = vec![Type::Int32];
    let outputs = vec![column(0), constant(ExecValue::Integer(0))];
    let kept = vec![0];
    proof {
        assert(types@ =~= seq![Type::Int32]);
        assert(!types@.contains(Type::Variant));
        assert(read_columns(kept@) =~= one_column());
        assert(expression_views(outputs@) =~= with_mark(one_column()));
    }
    let_through_gate(
        dates,
        gate,
        &types,
        outputs,
        kept,
        Ghost(date_rows),
        Ghost(gate_for(found_rows, least as int, false)),
    )
}

/// The sales of the first run are sales.
proof fn selected_sales_are_sales(query: Query, sales: Rows, dates: Rows)
    requires
        are_sale_rows(sales),
    ensures
        are_sale_rows(first_sales(query, sales)),
        are_sale_rows(sales_shipped_on(sales, dates)),
{
    assert forall|sale: Row| #[trigger] first_sales(query, sales).count(sale)
        > 0 implies is_sale_row(sale) by {
        assert(sales.count(sale) > 0);
    }
    assert forall|sale: Row| #[trigger] sales_shipped_on(sales, dates).count(sale)
        > 0 implies is_sale_row(sale) by {
        assert(sales.count(sale) > 0);
    }
}

/// Reads the sales from some warehouses on some dates.
fn select_first_sales(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    warehouses: RecordBatchOperatorSpec,
    dates: RecordBatchOperatorSpec,
    Ghost(query): Ghost<Query>,
) -> (selected: RecordBatchOperatorSpec)
    requires
        accepts_table_types(1, table.column_types()),
        warehouses.worker_count() == worker_count(*dispatcher),
        dates.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            warehouses,
            nameless(query.warehouses, query.shorten),
            table_types(WAREHOUSES as int),
        ),
        sends_exactly(dates, query.ship_dates, seq![Type::Int32]),
    ensures
        selected.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            selected,
            first_sales(
                query,
                project(table_rows(table.rows_by_row_group()), read_columns(sale_columns())),
            ),
            sale_types(),
        ),
{
    let columns = vec![2, 14, 13, 11, 0];
    let types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    let key_columns = vec![1, 0];
    let filter_columns = vec![1, 0];
    proof {
        assert(columns@ =~= sale_columns());
        assert(types@ =~= sale_types());
        assert(pick_columns(table.column_types(), columns@) =~= sale_types());
        assert(key_columns@ =~= seq![1usize, 0usize]);
        assert(filter_columns@ =~= seq![1usize, 0usize]);
    }
    let ghost key_rows = seq![nameless(query.warehouses, query.shorten), query.ship_dates];
    let ghost key_types = seq![table_types(WAREHOUSES as int), seq![Type::Int32]];
    select_rows_with_keys(
        dispatcher,
        table,
        columns,
        &types,
        vec![warehouses, dates],
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// Reads the sales on some dates.
fn select_sales_on_dates(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    dates: RecordBatchOperatorSpec,
    Ghost(date_rows): Ghost<Rows>,
) -> (selected: RecordBatchOperatorSpec)
    requires
        accepts_table_types(1, table.column_types()),
        dates.worker_count() == worker_count(*dispatcher),
        sends_exactly(dates, date_rows, seq![Type::Int32]),
    ensures
        selected.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            selected,
            sales_shipped_on(
                project(table_rows(table.rows_by_row_group()), read_columns(sale_columns())),
                date_rows,
            ),
            sale_types(),
        ),
{
    let columns = vec![2, 14, 13, 11, 0];
    let types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    let key_columns = vec![0];
    let filter_columns = vec![0];
    proof {
        assert(columns@ =~= sale_columns());
        assert(types@ =~= sale_types());
        assert(pick_columns(table.column_types(), columns@) =~= sale_types());
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![0usize]);
    }
    let ghost key_rows = seq![date_rows];
    let ghost key_types = seq![seq![Type::Int32]];
    select_rows_with_keys(
        dispatcher,
        table,
        columns,
        &types,
        vec![dates],
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// The rows to sort: the groups of the first run if they are enough, and else all groups of the
/// plan.
fn find_rows_to_sort(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
    least: usize,
) -> (groups: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        tables.len() == table_count(),
        forall|table: int|
            0 <= table < tables.len() ==> accepts_table_types(
                table,
                (#[trigger] tables[table]).column_types(),
            ),
        are_sale_rows(sales_read(rows_of_tables(tables@))),
        least <= i64::MAX,
    ensures
        groups.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            groups,
            rows_to_sort(
                whole_query(rows_of_tables(tables@), constants.rows()[0], functions@),
                sales_read(rows_of_tables(tables@)),
                least as int,
            ),
            delay_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost read = tables_read(all_tables);
    let ghost query = whole_query(all_tables, constants.rows()[0], functions@);
    let ghost sales = sales_read(all_tables);
    let ghost first_warehouses = nameless(read.warehouses, functions[0]);
    let ghost found_rows = first_groups(query, sales);
    let ghost dates_again = dates_to_run_again(query, sales, least as int);
    let shorten = &functions[0];
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
        assert(shorten.argument_types() =~= seq![Type::Utf8]);
        selected_sales_are_sales(query, sales, dates_again);
    }
    let columns = vec![2, 0];
    proof {
        assert(columns@ =~= warehouse_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= table_types(WAREHOUSES as int));
    }
    let scanned = scan_rows(dispatcher, &tables[0], columns);
    assert(sends_exactly(scanned, read.warehouses, table_types(WAREHOUSES as int)));
    let (to_name, all_warehouses, shared_warehouses) = share_with_two(scanned);
    let without_name = keep_nameless(to_name, shorten, Ghost(read.warehouses));
    let (warehouse_keys, warehouses_to_join, shared_nameless) = share_with_two(without_name);
    let dates = find_ship_dates(dispatcher, constants, &tables[2]);
    assert(sends_exactly(dates, query.ship_dates, seq![Type::Int32]));
    let (dates_of_first, all_dates, shared_dates) = share_with_two(dates);

    // The first run.
    let selected = select_first_sales(
        dispatcher,
        &tables[1],
        warehouse_keys,
        dates_of_first,
        Ghost(query),
    );
    let lookups_of_first = scan_lookup_tables(
        dispatcher,
        tables,
        warehouses_to_join,
        Ghost(first_warehouses),
    );
    let ghost tables_of_first = LookupTables { warehouses: first_warehouses, ..read };
    assert(query_of(tables_of_first, constants.rows()[0], functions[0]) == first_query(query));
    let found = count_groups(
        dispatcher,
        constants,
        shorten,
        lookups_of_first,
        selected,
        Ghost(tables_of_first),
        Ghost(first_sales(query, sales)),
    );
    assert(sends_exactly(found, found_rows, delay_types()));
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int128,
        Type::Int128,
        Type::Int128,
        Type::Int128,
        Type::Int128,
    ];
    assert(types@ =~= delay_types());
    let (found_to_pass, found_to_count, shared_found) = share_with_two(found);
    let counted = count_rows(found_to_count, &types, Ghost(found_rows));
    let (count_for_first, count_for_dates, shared_count) = share_with_two(counted);
    let passed = let_first_through(
        found_to_pass,
        count_for_first,
        least,
        &types,
        Ghost(found_rows),
    );

    // The second run, which has no date and so reads no sale if the first one is enough.
    let dates_left = let_dates_through(
        all_dates,
        count_for_dates,
        least,
        Ghost(query.ship_dates),
        Ghost(found_rows),
    );
    assert(sends_exactly(dates_left, dates_again, seq![Type::Int32]));
    let selected_again = select_sales_on_dates(
        dispatcher,
        &tables[1],
        dates_left,
        Ghost(dates_again),
    );
    let lookups_again = scan_lookup_tables(
        dispatcher,
        tables,
        all_warehouses,
        Ghost(read.warehouses),
    );
    let groups_again = count_groups(
        dispatcher,
        constants,
        shorten,
        lookups_again,
        selected_again,
        Ghost(read),
        Ghost(sales_shipped_on(sales, dates_again)),
    );

    // Both together: one of the two has no rows.
    let both = unite_rows(passed, groups_again, &types);
    let with_count = run_with_source(shared_count, both);
    let with_found = run_with_source(shared_found, with_count);
    let with_dates = run_with_source(shared_dates, with_found);
    let with_nameless = run_with_source(shared_nameless, with_dates);
    run_with_source(shared_warehouses, with_nameless)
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
    let ghost given = constants.rows()[0];
    let ghost all_tables = rows_of_tables(tables@);
    let ghost query = whole_query(all_tables, given, functions@);
    let ghost sales = sales_read(all_tables);
    let (row_count, offset) = (
        read_count_constant(constants, 20),
        read_count_constant(constants, 21),
    );
    if row_count > i64::MAX as usize - offset {
        return fail_plan(dispatcher, "there are too many rows to return");
    }
    let least = row_count + offset;
    proof {
        read_rows_have_values(tables, given, functions@);
    }
    let groups = find_rows_to_sort(dispatcher, constants, tables, functions, least);
    let ghost rows_sent = rows_to_sort(query, sales, least as int);
    let order_by = vec![
        OrderBy::new(0, false, true),
        OrderBy::new(1, false, true),
        OrderBy::new(2, false, true),
    ];
    proof {
        assert(can_be_sorted(delay_types(), order_by@));
        assert(sort_keys(order_by@) =~= delay_order());
    }
    let ordered = sort_and_limit_rows(groups, order_by, row_count, offset, Ghost(delay_types()));
    let ghost sent_answers = limit(
        sort(rows_sent, delay_order()),
        Value::Integer(row_count as int),
        Value::Integer(offset as int),
    );
    let ghost answers = plan_answers(all_tables, given, functions@);
    assert(sends_in_order(ordered, sent_answers, delay_types()));
    proof {
        plan_sorts_the_groups(all_tables, given, functions@);
        assert forall|output: Seq<Row>| #[trigger] sent_answers(output) implies answers(output) by {
            sorted_rows_give_the_answer(query, sales, (row_count as int, offset as int), output);
        }
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            ordered.can_send(sent, true) implies is_an_answer(sent, answers) by {
            assert(is_an_answer(sent, sent_answers));
        }
    }
    return_in_order(ordered, Ghost(answers), Ghost(delay_types()))
}

} // verus!
