//! The chain that runs in place of the plan: every step of the plan, one after the other.
//!
//! The days of the year, the kinds of shoppers and the stores of the state that are asked for
//! are found first, each from its own small table. Each of them has two readers: its join, and
//! `scan_wanted_sales`, which in place of the plan's scan of all sales only sends the sales
//! that have the key of a day, a kind of shopper and a store. That is all that the three joins
//! keep. The rest of the plan joins the sales with the three and with the items. What comes
//! out is read three times: for the averages of each id and state, of each id, and of all.

mod kit_bound;
mod kit_compute;
mod kit_expression;
mod kit_fail;
mod kit_filter;
mod kit_group;
mod kit_group_keys;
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
mod kit_share;
mod kit_union;
mod kit_value;
mod kit_distinct_keys;
mod page_key_tables;
mod page_differences;
mod page_sparse_keys;
mod page_runs;
mod page_levels;
mod page_level_counts;
mod page_column_rows;
mod page_key_chains;
mod page_key_rows;
mod page_prune_row_groups;
mod page_ranges;
mod page_requested_ranges;
mod page_select_for_plan;
mod page_select_requested;
mod page_select_rows;
mod plan_parts;

use self::kit_compute::compute_rows;
use self::kit_expression::{
    ExecExpression, arithmetic, cast, column, compare, constant, expression_views, read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{
    GroupFunction, aggregate_all_rows, group_functions, group_rows, group_types,
};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_sides::join_keeping_first;
use self::kit_joined_keys::{
    first_of_pair_has_a_key, projected_row_has_all_columns, second_of_pair_has_a_key,
};
use self::kit_lost_rows::{
    join_loses_no_other_rows, join_with_lost_misses_no_row, sends_all_but,
};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::ExecNumberType;
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::{ExecValue, read_count_constant, read_int32_constant};
use self::page_key_chains::is_equal_to_a_key;
use self::page_select_for_plan::{has_key_of_no_row, select_rows_with_keys};
use self::plan_parts::{
    all_averages, all_items, all_sales, all_seven, all_six, averages_of_all, averages_of_ids,
    averages_of_states, by_id_and_state, days_of_year, first_averages, first_in_order,
    has_traits, id_and_averages, id_and_state, id_first, id_state_and_averages, is_day_of_sale,
    is_in_state, is_in_year, is_item_of_sale, is_shopper_of_sale, is_store_of_sale, key_and_id,
    key_and_state, key_and_traits, key_and_year, keys_and_amounts, only_averages, only_first,
    sale_after_day, sale_after_shopper, sale_and_id, sales_in_state, sales_in_year,
    sales_to_shoppers, sales_with_ids, state_and_sale, stores_in_state, sums_and_counts,
    wanted_sales, wanted_shoppers, with_mark_of_all, with_mark_of_id, with_mark_of_state,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{
    evaluate_each, filter, passes_all, project, read_columns, union_all,
};
use sql_semantics::sql::order::{limit, project_in_order, sort};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The plan is the first averages.
proof fn plan_is_first_averages(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == first_averages(tables, constants),
{
}

/// Whether these are the tables that the plan reads.
spec fn are_tables_of_plan(tables: Seq<Arc<ParquetTable>>) -> bool {
    &&& tables.len() == table_count()
    &&& forall|table: int|
        0 <= table < tables.len() ==> accepts_table_types(
            table,
            (#[trigger] tables[table]).column_types(),
        )
}

/// The types of the columns of a sale as the scan sends it: four keys, the quantity and three
/// amounts of money.
spec fn types_of_sales() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ]
}

/// The types of the key and the state of a store.
spec fn types_of_stores() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8]
}

/// The types of a wanted sale: the id, the state, the quantity and three amounts of money.
spec fn types_of_wanted() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ]
}

/// The types of the averages: the id, the state, the mark and the four averages.
spec fn types_of_averages() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
    ]
}

/// The keys of the days of the year, from the table of days.
fn find_days_of_year(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (days: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            days,
            days_of_year(rows_of_tables(tables@), constants.rows()[0]),
            seq![Type::Int32],
        ),
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(rows_of_tables(tables@)[3] == table_rows(tables[3].rows_by_row_group()));
    }
    let columns = vec![0, 6];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_and_year());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[3], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 3))),
    ];
    assert(expression_views(conditions@) =~= is_in_year(given));
    let kept_days = keep_rows(all_days, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    pick_columns_of(kept_days, columns, Ghost(types@))
}

/// The keys of the kinds of shoppers that are asked for, from the table of the kinds of
/// shoppers.
fn find_wanted_shoppers(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok(shoppers) ==> {
            &&& shoppers.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                shoppers,
                wanted_shoppers(rows_of_tables(tables@), constants.rows()[0]),
                seq![Type::Int32],
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(rows_of_tables(tables@)[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let columns = vec![0, 1, 2, 3];
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_and_traits());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
    }
    let all_shoppers = scan_rows(dispatcher, &tables[2], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, read_constant(constants, 0, &Type::Utf8)?),
        compare(column(2), CompareType::Equal, read_constant(constants, 1, &Type::Utf8)?),
        compare(column(3), CompareType::Equal, read_constant(constants, 2, &Type::Utf8)?),
    ];
    assert(expression_views(conditions@) =~= has_traits(given));
    let kept_shoppers = keep_rows(all_shoppers, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    Ok(pick_columns_of(kept_shoppers, columns, Ghost(types@)))
}

/// The stores in the state that is asked for, each with its key and the state, from the table
/// of stores.
fn find_stores_in_state(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok(stores) ==> {
            &&& stores.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                stores,
                stores_in_state(rows_of_tables(tables@), constants.rows()[0]),
                types_of_stores(),
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let columns = vec![0, 24];
    let types = vec![Type::Int32, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_and_state());
        assert(pick_columns(tables[0].column_types(), columns@) =~= types@);
        assert(types@ =~= types_of_stores());
    }
    let all_stores = scan_rows(dispatcher, &tables[0], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, read_constant(constants, 4, &Type::Utf8)?),
    ];
    assert(expression_views(conditions@) =~= is_in_state(given));
    Ok(keep_rows(all_stores, conditions, &types))
}

/// Whether the scan of the sales leaves a sale out: its day, its kind of shopper or its store
/// is the key of none that is asked for.
spec fn is_left_out(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    has_key_of_no_row(
        seq![
            wanted_shoppers(tables, constants),
            stores_in_state(tables, constants),
            days_of_year(tables, constants),
        ],
        seq![0usize, 0usize, 0usize],
        seq![3usize, 2usize, 0usize],
    )
}

/// Whether a sale to a shopper, which starts with its day and has its store third, is on no
/// day of the year or in no store of the state.
spec fn has_no_day_or_store(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    |row: Row|
        !is_equal_to_a_key(row[0], days_of_year(tables, constants), 0) || !is_equal_to_a_key(
            row[2],
            stores_in_state(tables, constants),
            0,
        )
}

/// Whether a sale in the year, which has its store second, is in no store of the state.
spec fn has_no_store(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[1], stores_in_state(tables, constants), 0)
}

/// The sales that have the key of a day of the year, of one of the kinds of shoppers and of a
/// store of the state, with the columns of `keys_and_amounts`. The kinds of shoppers come
/// first, because the fewest sales pass them. The sales are stored by their day, so the row
/// groups without a day of the year are left out as a whole.
fn scan_wanted_sales(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (days, shoppers, stores): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(given): Ghost<Row>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        days.worker_count() == worker_count(*dispatcher),
        shoppers.worker_count() == worker_count(*dispatcher),
        stores.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, days_of_year(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(shoppers, wanted_shoppers(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(stores, stores_in_state(rows_of_tables(tables@), given), types_of_stores()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_all_but(
            sales,
            all_sales(rows_of_tables(tables@)),
            is_left_out(rows_of_tables(tables@), given),
            types_of_sales(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![0, 2, 7, 4, 10, 12, 19, 13];
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(read_columns(columns@) =~= keys_and_amounts());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
        assert(types@ =~= types_of_sales());
    }
    let ghost key_rows = seq![
        wanted_shoppers(all_tables, given),
        stores_in_state(all_tables, given),
        days_of_year(all_tables, given),
    ];
    let ghost key_types = seq![seq![Type::Int32], types_of_stores(), seq![Type::Int32]];
    let ghost key_chains = seq![shoppers, stores, days];
    let chains_with_keys = vec![shoppers, stores, days];
    let (key_columns, filter_columns) = (vec![0, 0, 0], vec![3, 2, 0]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize, 0usize]);
        assert(filter_columns@ =~= seq![3usize, 2usize, 0usize]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[1],
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// A sale that the scan leaves out, and that is to one of the kinds of shoppers, is on no day of
/// the year or in no store of the state: so is the row that the join with the kinds of
/// shoppers makes of it.
proof fn a_sale_left_out_to_a_shopper_has_no_day_or_store(
    tables: Seq<Rows>,
    constants: Row,
    sale: Row,
    shopper: Row,
)
    requires
        all_sales(tables).count(sale) > 0,
        is_left_out(tables, constants)(sale),
        wanted_shoppers(tables, constants).count(shopper) > 0,
        passes_all(is_shopper_of_sale(), sale + shopper),
    ensures
        has_no_day_or_store(tables, constants)(evaluate_each(sale_after_shopper(), sale + shopper)),
{
    let key_rows = seq![
        wanted_shoppers(tables, constants),
        stores_in_state(tables, constants),
        days_of_year(tables, constants),
    ];
    projected_row_has_all_columns(tables[1], keys_and_amounts(), sale);
    projected_row_has_all_columns(
        filter(project(tables[2], key_and_traits()), has_traits(constants)),
        only_first(),
        shopper,
    );
    first_of_pair_has_a_key(
        sale,
        shopper,
        is_shopper_of_sale(),
        3,
        0,
        wanted_shoppers(tables, constants),
    );
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            sale[seq![3usize, 2usize, 0usize][f] as int],
            #[trigger] key_rows[f],
            seq![0usize, 0usize, 0usize][f] as int,
        );
    assert(f == 0 || f == 1 || f == 2);
    let after = evaluate_each(sale_after_shopper(), sale + shopper);
    assert(after[0] == sale[0]);
    assert(after[2] == sale[2]);
}

/// A sale to a shopper that is on no day of the year or in no store of the state, and that is
/// on a day of the year, is in no store of the state: so is the row that the join with the
/// days makes of it.
proof fn a_sale_on_a_day_has_no_store(tables: Seq<Rows>, constants: Row, sale: Row, day: Row)
    requires
        sales_to_shoppers(tables, constants).count(sale) > 0,
        has_no_day_or_store(tables, constants)(sale),
        days_of_year(tables, constants).count(day) > 0,
        passes_all(is_day_of_sale(), sale + day),
    ensures
        has_no_store(tables, constants)(evaluate_each(sale_after_day(), sale + day)),
{
    projected_row_has_all_columns(
        filter(
            product(all_sales(tables), wanted_shoppers(tables, constants)),
            is_shopper_of_sale(),
        ),
        sale_after_shopper(),
        sale,
    );
    projected_row_has_all_columns(
        filter(project(tables[3], key_and_year()), is_in_year(constants)),
        only_first(),
        day,
    );
    first_of_pair_has_a_key(sale, day, is_day_of_sale(), 0, 0, days_of_year(tables, constants));
    let after = evaluate_each(sale_after_day(), sale + day);
    assert(after[1] == sale[2]);
}

/// A sale in the year that is in no store of the state is not joined with any of the stores.
proof fn a_sale_with_no_store_is_not_joined(tables: Seq<Rows>, constants: Row, store: Row, sale: Row)
    requires
        sales_in_year(tables, constants).count(sale) > 0,
        has_no_store(tables, constants)(sale),
        stores_in_state(tables, constants).count(store) > 0,
    ensures
        !passes_all(is_store_of_sale(), store + sale),
{
    if passes_all(is_store_of_sale(), store + sale) {
        projected_row_has_all_columns(
            filter(
                product(sales_to_shoppers(tables, constants), days_of_year(tables, constants)),
                is_day_of_sale(),
            ),
            sale_after_day(),
            sale,
        );
        assert(project(tables[0], key_and_state()).count(store) > 0);
        projected_row_has_all_columns(tables[0], key_and_state(), store);
        second_of_pair_has_a_key(
            store,
            sale,
            is_store_of_sale(),
            0,
            1,
            stores_in_state(tables, constants),
        );
    }
}

/// Every item: its key and its id.
fn scan_items(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (items:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        items.worker_count() == worker_count(*dispatcher),
        sends_exactly(items, all_items(rows_of_tables(tables@)), seq![Type::Int32, Type::Utf8]),
{
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= key_and_id());
        assert(pick_columns(tables[4].column_types(), columns@) =~= seq![Type::Int32, Type::Utf8]);
    }
    scan_rows(dispatcher, &tables[4], columns)
}

/// The sum in column `sum` divided by the count in column `count`, as floats.
fn divide_sum_by_count(sum: usize, count: usize) -> (average: ExecExpression)
    ensures
        average@ == plan_parts::average_of(sum as int, count as int),
{
    arithmetic(
        cast(column(sum), ExecNumberType::Double),
        ArithmeticOperator::Divide,
        cast(column(count), ExecNumberType::Double),
        ExecNumberType::Double,
    )
}

/// The sums and counts of the four amounts of the wanted sales, which are in columns 2 to 5.
fn sum_and_count_amounts() -> (functions: Vec<GroupFunction>)
    ensures
        group_functions(functions@, types_of_wanted()) == sums_and_counts(),
        functions@ == seq![
            GroupFunction::Sum(2),
            GroupFunction::Sum(3),
            GroupFunction::Sum(4),
            GroupFunction::Sum(5),
            GroupFunction::Count(2),
            GroupFunction::Count(3),
            GroupFunction::Count(4),
            GroupFunction::Count(5),
        ],
{
    let functions = vec![
        GroupFunction::Sum(2),
        GroupFunction::Sum(3),
        GroupFunction::Sum(4),
        GroupFunction::Sum(5),
        GroupFunction::Count(2),
        GroupFunction::Count(3),
        GroupFunction::Count(4),
        GroupFunction::Count(5),
    ];
    assert(group_functions(functions@, types_of_wanted()) =~= sums_and_counts());
    functions
}

/// The types of the wanted sales, as a list that a step can read.
fn list_types_of_wanted() -> (types: Vec<Type>)
    ensures
        types@ == types_of_wanted(),
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    assert(types@ =~= types_of_wanted());
    types
}

/// The types of the averages, as a list that a step can read.
fn list_types_of_averages() -> (types: Vec<Type>)
    ensures
        types@ == types_of_averages(),
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
    ];
    assert(types@ =~= types_of_averages());
    types
}

/// The averages of each id and state of the wanted sales that `sales` sends.
fn average_by_id_and_state(
    sales: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(rows): Ghost<Rows>,
) -> (averages: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(sales, rows, types_of_wanted()),
    ensures
        averages.worker_count() == sales.worker_count(),
        sends_exactly(
            averages,
            averages_of_states(rows, constants.rows()[0]),
            types_of_averages(),
        ),
{
    let ghost given = constants.rows()[0];
    let types = list_types_of_wanted();
    let keys = vec![0, 1];
    let functions = sum_and_count_amounts();
    let sum_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Int128,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int64,
        Type::Int64,
        Type::Int64,
        Type::Int64,
    ];
    proof {
        assert(read_columns(keys@) =~= id_and_state());
        assert(group_types(types@, keys@, functions@) =~= sum_types@);
    }
    let summed = group_rows(sales, keys, functions, &types);
    assert(sends_exactly(summed, aggregate(rows, id_and_state(), sums_and_counts()), sum_types@));
    let outputs = vec![
        column(0),
        column(1),
        divide_sum_by_count(2, 6),
        divide_sum_by_count(3, 7),
        divide_sum_by_count(4, 8),
        divide_sum_by_count(5, 9),
    ];
    assert(expression_views(outputs@) =~= id_state_and_averages());
    let divided_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
    ];
    let divided = compute_rows(summed, outputs, &sum_types, &divided_types);
    let outputs = vec![
        column(0),
        column(1),
        constant(read_int32_constant(constants, 5)),
        column(2),
        column(3),
        column(4),
        column(5),
    ];
    assert(expression_views(outputs@) =~= with_mark_of_state(given));
    let average_types = list_types_of_averages();
    compute_rows(divided, outputs, &divided_types, &average_types)
}

/// The averages of each id of the wanted sales that `sales` sends.
fn average_by_id(
    sales: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(rows): Ghost<Rows>,
) -> (averages: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(sales, rows, types_of_wanted()),
    ensures
        averages.worker_count() == sales.worker_count(),
        sends_exactly(averages, averages_of_ids(rows, constants.rows()[0]), types_of_averages()),
{
    let ghost given = constants.rows()[0];
    let types = list_types_of_wanted();
    let keys = vec![0];
    let functions = sum_and_count_amounts();
    let sum_types = vec![
        Type::Utf8,
        Type::Int128,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int64,
        Type::Int64,
        Type::Int64,
        Type::Int64,
    ];
    proof {
        assert(read_columns(keys@) =~= only_first());
        assert(group_types(types@, keys@, functions@) =~= sum_types@);
    }
    let summed = group_rows(sales, keys, functions, &types);
    assert(sends_exactly(summed, aggregate(rows, only_first(), sums_and_counts()), sum_types@));
    let outputs = vec![
        column(0),
        divide_sum_by_count(1, 5),
        divide_sum_by_count(2, 6),
        divide_sum_by_count(3, 7),
        divide_sum_by_count(4, 8),
    ];
    assert(expression_views(outputs@) =~= id_and_averages());
    let divided_types = vec![
        Type::Utf8,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
    ];
    let divided = compute_rows(summed, outputs, &sum_types, &divided_types);
    let outputs = vec![
        column(0),
        constant(ExecValue::Null),
        constant(read_int32_constant(constants, 6)),
        column(1),
        column(2),
        column(3),
        column(4),
    ];
    assert(expression_views(outputs@) =~= with_mark_of_id(given));
    let average_types = list_types_of_averages();
    compute_rows(divided, outputs, &divided_types, &average_types)
}

/// The averages of all wanted sales that `sales` sends: one row.
fn average_all(
    sales: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(rows): Ghost<Rows>,
) -> (averages: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(sales, rows, types_of_wanted()),
    ensures
        averages.worker_count() == sales.worker_count(),
        sends_exactly(averages, averages_of_all(rows, constants.rows()[0]), types_of_averages()),
{
    let ghost given = constants.rows()[0];
    let types = list_types_of_wanted();
    let functions = sum_and_count_amounts();
    let sum_types = vec![
        Type::Int128,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int64,
        Type::Int64,
        Type::Int64,
        Type::Int64,
    ];
    proof {
        assert(functions@.map_values(|function: GroupFunction| function.result_type(types@))
            =~= sum_types@);
        assert(Seq::<Expression>::empty() =~= seq![]);
    }
    let summed = aggregate_all_rows(sales, functions, &types);
    assert(sends_exactly(summed, aggregate(rows, seq![], sums_and_counts()), sum_types@));
    let outputs = vec![
        divide_sum_by_count(0, 4),
        divide_sum_by_count(1, 5),
        divide_sum_by_count(2, 6),
        divide_sum_by_count(3, 7),
    ];
    assert(expression_views(outputs@) =~= only_averages());
    let divided_types = vec![Type::Float64, Type::Float64, Type::Float64, Type::Float64];
    let divided = compute_rows(summed, outputs, &sum_types, &divided_types);
    let outputs = vec![
        constant(ExecValue::Null),
        constant(ExecValue::Null),
        constant(read_int32_constant(constants, 7)),
        column(0),
        column(1),
        column(2),
        column(3),
    ];
    assert(expression_views(outputs@) =~= with_mark_of_all(given));
    let average_types = list_types_of_averages();
    compute_rows(divided, outputs, &divided_types, &average_types)
}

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
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    proof {
        plan_is_first_averages(all_tables, given, functions@);
    }
    let row_count = read_count_constant(constants, 8);
    let offset = read_count_constant(constants, 9);
    let key_type = vec![Type::Int32];
    assert(key_type@ =~= seq![Type::Int32]);
    let store_types = vec![Type::Int32, Type::Utf8];
    assert(store_types@ =~= types_of_stores());

    // The days, kinds of shoppers and stores that are asked for. Each is read once and has two
    // readers: one for its join, and one for the scan of the sales.
    let ghost day_rows = days_of_year(all_tables, given);
    let ghost shopper_rows = wanted_shoppers(all_tables, given);
    let ghost store_rows = stores_in_state(all_tables, given);
    let all_days = find_days_of_year(dispatcher, constants, tables);
    let (mut day_readers, shared_days) = share_rows(all_days, 2);
    let ghost both_day_readers = day_readers@;
    let day_keys = day_readers.pop().unwrap();
    let days = day_readers.pop().unwrap();
    assert(day_keys == both_day_readers[1] && days == both_day_readers[0]);
    assert(sends_exactly(days, day_rows, key_type@));
    assert(sends_exactly(day_keys, day_rows, key_type@));
    let all_shoppers = match find_wanted_shoppers(dispatcher, constants, tables) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let (mut shopper_readers, shared_shoppers) = share_rows(all_shoppers, 2);
    let ghost both_shopper_readers = shopper_readers@;
    let shopper_keys = shopper_readers.pop().unwrap();
    let shoppers = shopper_readers.pop().unwrap();
    assert(shopper_keys == both_shopper_readers[1] && shoppers == both_shopper_readers[0]);
    assert(sends_exactly(shoppers, shopper_rows, key_type@));
    assert(sends_exactly(shopper_keys, shopper_rows, key_type@));
    let all_stores = match find_stores_in_state(dispatcher, constants, tables) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let (mut store_readers, shared_stores) = share_rows(all_stores, 2);
    let ghost both_store_readers = store_readers@;
    let store_keys = store_readers.pop().unwrap();
    let stores = store_readers.pop().unwrap();
    assert(store_keys == both_store_readers[1] && stores == both_store_readers[0]);
    assert(sends_exactly(stores, store_rows, store_types@));
    assert(sends_exactly(store_keys, store_rows, store_types@));

    // The sales that have a key of each of the three.
    let sales = scan_wanted_sales(dispatcher, tables, (day_keys, shopper_keys, store_keys), Ghost(given));
    let sale_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    assert(sale_types@ =~= types_of_sales());
    let ghost sale_rows = all_sales(all_tables);
    let ghost is_left_out = is_left_out(all_tables, given);
    assert(sends_all_but(sales, sale_rows, is_left_out, sale_types@));

    // The sales to the kinds of shoppers.
    let (keys, keys_of_shoppers) = (vec![3], vec![0]);
    let (kept, kept_of_shoppers) = (vec![0, 1, 2, 4, 5, 6, 7], vec![0]);
    let to_shoppers_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 8, keys_of_shoppers@) =~= is_shopper_of_sale());
        assert(joined_columns(kept@, 8, kept_of_shoppers@) =~= sale_after_shopper());
        assert(pick_columns(sale_types@, kept@) + pick_columns(key_type@, kept_of_shoppers@)
            =~= to_shoppers_types@);
    }
    let to_shoppers = join_on_equal_columns(
        sales,
        shoppers,
        (&sale_types, &key_type),
        (keys, keys_of_shoppers),
        (kept, kept_of_shoppers),
    );
    let ghost to_shoppers_rows = sales_to_shoppers(all_tables, given);
    let ghost has_no_day_or_store = has_no_day_or_store(all_tables, given);
    proof {
        assert forall|sale: Row, shopper: Row|
            #![trigger sale_rows.count(sale), shopper_rows.count(shopper)]
            sale_rows.count(sale) > 0 && is_left_out(sale) && shopper_rows.count(shopper) > 0
                && passes_all(is_shopper_of_sale(), sale + shopper) implies has_no_day_or_store(
            evaluate_each(sale_after_shopper(), sale + shopper),
        ) by {
            a_sale_left_out_to_a_shopper_has_no_day_or_store(all_tables, given, sale, shopper);
        }
        join_loses_no_other_rows(
            to_shoppers,
            (sales, sale_rows, is_left_out, sale_types@),
            (shoppers, shopper_rows, key_type@),
            is_shopper_of_sale(),
            sale_after_shopper(),
            has_no_day_or_store,
            to_shoppers_types@,
        );
    }
    assert(sends_all_but(to_shoppers, to_shoppers_rows, has_no_day_or_store, to_shoppers_types@));

    // Of these, the sales on the days of the year.
    let (keys, keys_of_days) = (vec![0], vec![0]);
    let (kept, kept_of_days) = (vec![1, 2, 3, 4, 5, 6], vec![0]);
    let in_year_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 8, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 8, kept_of_days@) =~= sale_after_day());
        assert(pick_columns(to_shoppers_types@, kept@) + pick_columns(key_type@, kept_of_days@)
            =~= in_year_types@);
    }
    let in_year = join_on_equal_columns(
        to_shoppers,
        days,
        (&to_shoppers_types, &key_type),
        (keys, keys_of_days),
        (kept, kept_of_days),
    );
    let ghost in_year_rows = sales_in_year(all_tables, given);
    let ghost has_no_store = has_no_store(all_tables, given);
    proof {
        assert forall|sale: Row, day: Row|
            #![trigger to_shoppers_rows.count(sale), day_rows.count(day)]
            to_shoppers_rows.count(sale) > 0 && has_no_day_or_store(sale) && day_rows.count(day) > 0
                && passes_all(is_day_of_sale(), sale + day) implies has_no_store(
            evaluate_each(sale_after_day(), sale + day),
        ) by {
            a_sale_on_a_day_has_no_store(all_tables, given, sale, day);
        }
        join_loses_no_other_rows(
            in_year,
            (to_shoppers, to_shoppers_rows, has_no_day_or_store, to_shoppers_types@),
            (days, day_rows, key_type@),
            is_day_of_sale(),
            sale_after_day(),
            has_no_store,
            in_year_types@,
        );
    }
    assert(sends_all_but(in_year, in_year_rows, has_no_store, in_year_types@));

    // Of these, the sales in a store of the state. The plan has the stores first: they are the
    // side that is kept in memory.
    let (keys, keys_of_sales) = (vec![0], vec![1]);
    let (kept, kept_of_sales) = (vec![1], vec![0, 2, 3, 4, 5]);
    let in_state_types = vec![
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(equal_columns(keys@, 2, keys_of_sales@) =~= is_store_of_sale());
        assert(joined_columns(kept@, 2, kept_of_sales@) =~= state_and_sale());
        assert(pick_columns(store_types@, kept@) + pick_columns(in_year_types@, kept_of_sales@)
            =~= in_state_types@);
    }
    let in_state = join_keeping_first(
        stores,
        in_year,
        (&store_types, &in_year_types),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    let ghost in_state_rows = sales_in_state(all_tables, given);
    proof {
        assert forall|store: Row, sale: Row|
            #![trigger store_rows.count(store), in_year_rows.count(sale)]
            in_year_rows.count(sale) > 0 && has_no_store(sale) && store_rows.count(store)
                > 0 implies !passes_all(is_store_of_sale(), store + sale) by {
            a_sale_with_no_store_is_not_joined(all_tables, given, store, sale);
        }
        join_with_lost_misses_no_row(
            in_state,
            (stores, store_rows, store_types@),
            (in_year, in_year_rows, has_no_store, in_year_types@),
            is_store_of_sale(),
            state_and_sale(),
            in_state_types@,
        );
    }
    assert(sends_exactly(in_state, in_state_rows, in_state_types@));

    // The id of the item of each sale, which is then put in front.
    let items = scan_items(dispatcher, tables);
    let item_types = vec![Type::Int32, Type::Utf8];
    let (keys, keys_of_items) = (vec![1], vec![0]);
    let (kept, kept_of_items) = (vec![0, 2, 3, 4, 5], vec![1]);
    let with_id_types = vec![
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
    ];
    proof {
        assert(equal_columns(keys@, 6, keys_of_items@) =~= is_item_of_sale());
        assert(joined_columns(kept@, 6, kept_of_items@) =~= sale_and_id());
        assert(pick_columns(in_state_types@, kept@) + pick_columns(item_types@, kept_of_items@)
            =~= with_id_types@);
    }
    let with_ids = join_on_equal_columns(
        in_state,
        items,
        (&in_state_types, &item_types),
        (keys, keys_of_items),
        (kept, kept_of_items),
    );
    assert(sends_exactly(with_ids, sales_with_ids(all_tables, given), with_id_types@));
    let columns = vec![5, 0, 1, 2, 3, 4];
    proof {
        assert(read_columns(columns@) =~= id_first());
        assert(pick_columns(with_id_types@, columns@) =~= types_of_wanted());
    }
    let id_in_front = pick_columns_of(with_ids, columns, Ghost(with_id_types@));
    let columns = vec![0, 1, 2, 3, 4, 5];
    proof {
        assert(read_columns(columns@) =~= all_six());
        assert(pick_columns(types_of_wanted(), columns@) =~= types_of_wanted());
    }
    let wanted = pick_columns_of(id_in_front, columns, Ghost(types_of_wanted()));
    let ghost wanted_rows = wanted_sales(all_tables, given);
    assert(sends_exactly(wanted, wanted_rows, types_of_wanted()));

    // The wanted sales have three readers: the averages of each id and state, of each id, and
    // of all sales.
    let (mut sale_readers, shared_sales) = share_rows(wanted, 3);
    let ghost all_sale_readers = sale_readers@;
    let sales_for_all = sale_readers.pop().unwrap();
    let sales_for_ids = sale_readers.pop().unwrap();
    let sales_for_states = sale_readers.pop().unwrap();
    assert(sales_for_all == all_sale_readers[2] && sales_for_ids == all_sale_readers[1]
        && sales_for_states == all_sale_readers[0]);
    assert(sends_exactly(sales_for_states, wanted_rows, types_of_wanted()));
    assert(sends_exactly(sales_for_ids, wanted_rows, types_of_wanted()));
    assert(sends_exactly(sales_for_all, wanted_rows, types_of_wanted()));
    let of_states = average_by_id_and_state(sales_for_states, constants, Ghost(wanted_rows));
    let of_ids = average_by_id(sales_for_ids, constants, Ghost(wanted_rows));
    let of_all = average_all(sales_for_all, constants, Ghost(wanted_rows));
    let average_types = list_types_of_averages();
    let of_states_and_ids = unite_rows(of_states, of_ids, &average_types);
    let united = unite_rows(of_states_and_ids, of_all, &average_types);
    let columns = vec![0, 1, 2, 3, 4, 5, 6];
    proof {
        assert(read_columns(columns@) =~= all_seven());
        assert(pick_columns(types_of_averages(), columns@) =~= types_of_averages());
    }
    let averages = pick_columns_of(united, columns, Ghost(types_of_averages()));
    let ghost average_rows = all_averages(all_tables, given);
    assert(sends_exactly(averages, average_rows, types_of_averages()));

    // The first of them by their id and state, with all their columns.
    let order = vec![OrderBy::new(0, false, true), OrderBy::new(1, false, true)];
    assert(sort_keys(order@) =~= by_id_and_state());
    let sorted = sort_and_limit_rows(averages, order, row_count, offset, Ghost(types_of_averages()));
    assert(sends_in_order(sorted, first_in_order(all_tables, given), types_of_averages()));
    let columns = vec![0, 1, 2, 3, 4, 5, 6];
    proof {
        assert(read_columns(columns@) =~= all_seven());
        assert(pick_columns(types_of_averages(), columns@) =~= types_of_averages());
    }
    let in_order = pick_columns_of(sorted, columns, Ghost(types_of_averages()));
    let ghost answers = first_averages(all_tables, given);
    assert(sends_in_order(in_order, answers, types_of_averages()));
    // The whole plan runs with the four sources that its readers take their rows from.
    let with_sales = run_with_source(shared_sales, in_order);
    let with_stores = run_with_source(shared_stores, with_sales);
    let with_shoppers = run_with_source(shared_shoppers, with_stores);
    let whole = run_with_source(shared_days, with_shoppers);
    return_in_order(whole, Ghost(answers), Ghost(types_of_averages()))
}

} // verus!
