//! The chain that runs in place of the plan. The query returns the first hundred ids of items
//! with their averages, so the plan is first run for the items with the first ids alone, and
//! for all items only if too few of those ids have a sale that is asked for.
//!
//! The days of the year, the kinds of shoppers and the promotions that are asked for are found
//! first, each from its own small table. `find_averages` is every step of the plan for some
//! items: `scan_wanted_sales`, in place of the plan's scan of all sales, only sends the sales
//! that have the key of one of the items, a day, a kind of shopper and a promotion, which is
//! all that the four joins keep. The rest of the plan joins the sales with the four and
//! computes the averages for each id of an item. `first_item_averages.rs` proves that the first
//! rows of what is found are the first rows of the plan.

mod column_values;
mod fallback_gate;
mod first_item_averages;
mod first_rows;
mod group_lost_rows;
mod kit_bound;
mod kit_compute;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_expression;
mod kit_fail;
mod kit_filter;
mod kit_group;
mod kit_group_columns;
mod kit_group_keys;
mod kit_join;
mod kit_join_conditions;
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
mod later_ids;
mod lost_by_column;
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

use self::column_values::{all_are_wide, all_have, projected_are_wide, projected_have};
use self::fallback_gate::{
    count_first_rows, count_of, create_gate, gate_for, let_through_gate, mark_types, with_mark,
};
use self::first_item_averages::{
    fewer_items_are_wide, items_to_read_again, rows_to_sort, sorted_rows_give_the_answer,
    two_columns,
};
use self::kit_compute::compute_rows;
use self::kit_expression::{
    ExecExpression, arithmetic, cast, column, compare, constant, expression_views, or,
    read_constant, text,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_sides::join_keeping_first;
use self::kit_joined_keys::{first_of_pair_has_a_key, projected_row_has_all_columns};
use self::kit_lost_rows::{join_loses_no_other_rows, join_with_lost_misses_no_row, sends_all_but};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::ExecNumberType;
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::{ExecValue, read_count_constant, read_int32_constant};
use self::later_ids::{first_items, is_text_or_null, is_within};
use self::page_key_chains::is_equal_to_a_key;
use self::page_select_for_plan::{
    equal_values_have_a_key, has_key_of_no_row, select_rows_with_keys,
};
use self::plan_parts::{
    all_five, all_items, all_sales, averages_of, by_id, days_of_year, first_averages,
    has_channel_off, has_traits, id_and_amounts, id_and_averages, is_day_of_sale, is_in_year,
    is_item_of_sale, is_promotion_of_sale, is_shopper_of_sale, key_and_channels, key_and_id,
    key_and_traits, key_and_year, keys_and_amounts, only_first, promoted_sales, sale_after_day,
    sale_after_promotion, sale_after_shopper, sales_in_year, sales_to_shoppers,
    sales_with_ids_of, sums_and_counts, sums_of, wanted_promotions, wanted_shoppers,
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
use sql_semantics::facts::table_rows::each_row_is_in_a_row_group;
use sql_semantics::pipeline::shared_batches::SharedBatches;
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::{CompareType, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// The plan is the averages of the first ids.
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

/// The keys of the promotions that have one of the two channels off, from the table of
/// promotions.
fn find_wanted_promotions(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok(promotions) ==> {
            &&& promotions.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                promotions,
                wanted_promotions(rows_of_tables(tables@), constants.rows()[0]),
                seq![Type::Int32],
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0, 9, 14];
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_and_channels());
        assert(pick_columns(tables[4].column_types(), columns@) =~= types@);
    }
    let all_promotions = scan_rows(dispatcher, &tables[4], columns);
    let channels = vec![
        compare(column(1), CompareType::Equal, read_constant(constants, 4, &Type::Utf8)?),
        compare(column(2), CompareType::Equal, read_constant(constants, 5, &Type::Utf8)?),
    ];
    assert(expression_views(channels@) =~= has_channel_off(given)[0]->Or_0);
    let conditions = vec![or(channels)];
    assert(expression_views(conditions@) =~= has_channel_off(given));
    let kept_promotions = keep_rows(all_promotions, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    Ok(pick_columns_of(kept_promotions, columns, Ghost(types@)))
}

/// Whether the scan of the sales leaves a sale out: its item, its kind of shopper, its day or
/// its promotion is the key of none of those that the scan is given.
spec fn is_left_out(items: Rows, tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    has_key_of_no_row(
        seq![
            items,
            wanted_shoppers(tables, constants),
            days_of_year(tables, constants),
            wanted_promotions(tables, constants),
        ],
        seq![0usize, 0usize, 0usize, 0usize],
        seq![1usize, 2usize, 0usize, 3usize],
    )
}

/// Whether a sale to a shopper, which starts with its day and its item and has its promotion
/// third, is on no day of the year, has no promotion that is asked for or is of none of `items`.
spec fn lacks_day_promotion_or_item(items: Rows, tables: Seq<Rows>, constants: Row) -> spec_fn(
    Row,
) -> bool {
    |row: Row|
        !is_equal_to_a_key(row[0], days_of_year(tables, constants), 0) || !is_equal_to_a_key(
            row[2],
            wanted_promotions(tables, constants),
            0,
        ) || !is_equal_to_a_key(row[1], items, 0)
}

/// Whether a sale in the year, which starts with its item and its promotion, has no promotion
/// that is asked for or is of none of `items`.
spec fn lacks_promotion_or_item(items: Rows, tables: Seq<Rows>, constants: Row) -> spec_fn(
    Row,
) -> bool {
    |row: Row|
        !is_equal_to_a_key(row[1], wanted_promotions(tables, constants), 0) || !is_equal_to_a_key(
            row[0],
            items,
            0,
        )
}

/// Whether a sale with a promotion, which starts with its item, is of none of `items`.
spec fn lacks_item(items: Rows) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[0], items, 0)
}

/// The types of the columns of a sale with a promotion: the item, the quantity, the three
/// amounts of money and the promotion.
spec fn types_of_promoted() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ]
}

/// The types of an average row: the id and the four averages.
spec fn average_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Float64, Type::Float64, Type::Float64, Type::Float64]
}

/// The sales that have the key of one of the items, of a day of the year, of one of the kinds
/// of shoppers and of one of the promotions, with the columns of `keys_and_amounts`. The items
/// come first: when they are the items with the first ids, the fewest sales pass them. The
/// sales are stored by their day, so the row groups without a day of the year are left out as
/// a whole.
fn scan_wanted_sales(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (items, shoppers, days, promotions): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(item_rows): Ghost<Rows>,
    Ghost(given): Ghost<Row>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        items.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        shoppers.worker_count() == worker_count(*dispatcher),
        promotions.worker_count() == worker_count(*dispatcher),
        sends_exactly(items, item_rows, seq![Type::Int32, Type::Utf8]),
        sends_exactly(days, days_of_year(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(shoppers, wanted_shoppers(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(
            promotions,
            wanted_promotions(rows_of_tables(tables@), given),
            seq![Type::Int32],
        ),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_all_but(
            sales,
            all_sales(rows_of_tables(tables@)),
            is_left_out(item_rows, rows_of_tables(tables@), given),
            types_of_sales(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![0, 15, 4, 16, 18, 20, 27, 21];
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
        item_rows,
        wanted_shoppers(all_tables, given),
        days_of_year(all_tables, given),
        wanted_promotions(all_tables, given),
    ];
    let ghost key_types = seq![
        seq![Type::Int32, Type::Utf8],
        seq![Type::Int32],
        seq![Type::Int32],
        seq![Type::Int32],
    ];
    let ghost key_chains = seq![items, shoppers, days, promotions];
    let chains_with_keys = vec![items, shoppers, days, promotions];
    let (key_columns, filter_columns) = (vec![0, 0, 0, 0], vec![1, 2, 0, 3]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize, 0usize, 0usize]);
        assert(filter_columns@ =~= seq![1usize, 2usize, 0usize, 3usize]);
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

/// A sale that the scan leaves out, and that is to one of the kinds of shoppers, lacks one of
/// the other three keys: so does the row that the join with the kinds of shoppers makes of it.
proof fn a_sale_left_out_to_a_shopper_lacks_another_key(
    items: Rows,
    tables: Seq<Rows>,
    constants: Row,
    sale: Row,
    shopper: Row,
)
    requires
        all_sales(tables).count(sale) > 0,
        is_left_out(items, tables, constants)(sale),
        wanted_shoppers(tables, constants).count(shopper) > 0,
        passes_all(is_shopper_of_sale(), sale + shopper),
    ensures
        lacks_day_promotion_or_item(items, tables, constants)(
            evaluate_each(sale_after_shopper(), sale + shopper),
        ),
{
    let key_rows = seq![
        items,
        wanted_shoppers(tables, constants),
        days_of_year(tables, constants),
        wanted_promotions(tables, constants),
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
        2,
        0,
        wanted_shoppers(tables, constants),
    );
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            sale[seq![1usize, 2usize, 0usize, 3usize][f] as int],
            #[trigger] key_rows[f],
            seq![0usize, 0usize, 0usize, 0usize][f] as int,
        );
    assert(f == 0 || f == 1 || f == 2 || f == 3);
    let after = evaluate_each(sale_after_shopper(), sale + shopper);
    assert(after[0] == sale[0]);
    assert(after[1] == sale[1]);
    assert(after[2] == sale[3]);
}

/// A sale to a shopper that lacks one of the three keys, and that is on a day of the year, has
/// no promotion that is asked for or is of none of the items: so is the row that the join with
/// the days makes of it.
proof fn a_sale_on_a_day_lacks_promotion_or_item(
    items: Rows,
    tables: Seq<Rows>,
    constants: Row,
    sale: Row,
    day: Row,
)
    requires
        sales_to_shoppers(tables, constants).count(sale) > 0,
        lacks_day_promotion_or_item(items, tables, constants)(sale),
        days_of_year(tables, constants).count(day) > 0,
        passes_all(is_day_of_sale(), sale + day),
    ensures
        lacks_promotion_or_item(items, tables, constants)(
            evaluate_each(sale_after_day(), sale + day),
        ),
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
    assert(after[0] == sale[1]);
    assert(after[1] == sale[2]);
}

/// A sale in the year that has no promotion that is asked for or is of none of the items, and
/// that has one of the promotions, is of none of the items: so is the row that the join with
/// the promotions makes of it.
proof fn a_sale_with_a_promotion_lacks_item(
    items: Rows,
    tables: Seq<Rows>,
    constants: Row,
    sale: Row,
    promotion: Row,
)
    requires
        sales_in_year(tables, constants).count(sale) > 0,
        lacks_promotion_or_item(items, tables, constants)(sale),
        wanted_promotions(tables, constants).count(promotion) > 0,
        passes_all(is_promotion_of_sale(), sale + promotion),
    ensures
        lacks_item(items)(evaluate_each(sale_after_promotion(), sale + promotion)),
{
    projected_row_has_all_columns(
        filter(
            product(sales_to_shoppers(tables, constants), days_of_year(tables, constants)),
            is_day_of_sale(),
        ),
        sale_after_day(),
        sale,
    );
    projected_row_has_all_columns(
        filter(project(tables[4], key_and_channels()), has_channel_off(constants)),
        only_first(),
        promotion,
    );
    first_of_pair_has_a_key(
        sale,
        promotion,
        is_promotion_of_sale(),
        1,
        0,
        wanted_promotions(tables, constants),
    );
    let after = evaluate_each(sale_after_promotion(), sale + promotion);
    assert(after[0] == sale[0]);
}

/// A sale with a promotion that is of none of the items is not joined with any of them.
proof fn a_sale_lacking_item_is_not_joined(
    items: Rows,
    tables: Seq<Rows>,
    constants: Row,
    item: Row,
    sale: Row,
)
    requires
        items.count(item) > 0,
        item.len() == 2,
        promoted_sales(tables, constants).count(sale) > 0,
        lacks_item(items)(sale),
    ensures
        !passes_all(is_item_of_sale(), item + sale),
{
    projected_row_has_all_columns(
        filter(
            product(sales_in_year(tables, constants), wanted_promotions(tables, constants)),
            is_promotion_of_sale(),
        ),
        sale_after_promotion(),
        sale,
    );
    let pair = item + sale;
    if passes_all(is_item_of_sale(), pair) {
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(is_item_of_sale()[0], pair) == Value::Boolean(true));
        assert(pair[0] == item[0]);
        assert(pair[2] == sale[0]);
        equal_values_have_a_key(items, 0, item, sale[0]);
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
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= key_and_id());
        assert(pick_columns(tables[0].column_types(), columns@) =~= seq![Type::Int32, Type::Utf8]);
    }
    scan_rows(dispatcher, &tables[0], columns)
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

/// The types of the columns of a sale to a shopper: its day, its item, its promotion, the
/// quantity, the three amounts of money and the kind of shopper.
spec fn types_of_sales_to_shoppers() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ]
}

/// The types of the columns of a sale in the year: its item, its promotion, the quantity, the
/// three amounts of money and the day.
spec fn types_of_sales_in_year() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ]
}

/// The sales to the kinds of shoppers, of those that have a key of each of the four: the
/// scan of the sales and the plan's first join. A sale that lacks one of the other three keys
/// can be missing.
fn find_sales_to_shoppers(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    shoppers: RecordBatchOperatorSpec,
    (item_keys, shopper_keys, day_keys, promotion_keys): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(item_rows): Ghost<Rows>,
    Ghost(given): Ghost<Row>,
) -> (to_shoppers: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        item_keys.worker_count() == worker_count(*dispatcher),
        day_keys.worker_count() == worker_count(*dispatcher),
        shoppers.worker_count() == worker_count(*dispatcher),
        shopper_keys.worker_count() == worker_count(*dispatcher),
        promotion_keys.worker_count() == worker_count(*dispatcher),
        sends_exactly(item_keys, item_rows, seq![Type::Int32, Type::Utf8]),
        sends_exactly(day_keys, days_of_year(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(shoppers, wanted_shoppers(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(
            shopper_keys,
            wanted_shoppers(rows_of_tables(tables@), given),
            seq![Type::Int32],
        ),
        sends_exactly(
            promotion_keys,
            wanted_promotions(rows_of_tables(tables@), given),
            seq![Type::Int32],
        ),
    ensures
        to_shoppers.worker_count() == worker_count(*dispatcher),
        sends_all_but(
            to_shoppers,
            sales_to_shoppers(rows_of_tables(tables@), given),
            lacks_day_promotion_or_item(item_rows, rows_of_tables(tables@), given),
            types_of_sales_to_shoppers(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost shopper_rows = wanted_shoppers(all_tables, given);
    let key_type = vec![Type::Int32];
    assert(key_type@ =~= seq![Type::Int32]);

    // The sales that have a key of each of the four.
    let sales = scan_wanted_sales(
        dispatcher,
        tables,
        (item_keys, shopper_keys, day_keys, promotion_keys),
        Ghost(item_rows),
        Ghost(given),
    );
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
    let ghost is_left_out = is_left_out(item_rows, all_tables, given);
    assert(sends_all_but(sales, sale_rows, is_left_out, sale_types@));

    // The sales to the kinds of shoppers.
    let (keys, keys_of_shoppers) = (vec![2], vec![0]);
    let (kept, kept_of_shoppers) = (vec![0, 1, 3, 4, 5, 6, 7], vec![0]);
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
    let ghost lacks_three = lacks_day_promotion_or_item(item_rows, all_tables, given);
    proof {
        assert forall|sale: Row, shopper: Row|
            #![trigger sale_rows.count(sale), shopper_rows.count(shopper)]
            sale_rows.count(sale) > 0 && is_left_out(sale) && shopper_rows.count(shopper) > 0
                && passes_all(is_shopper_of_sale(), sale + shopper) implies lacks_three(
            evaluate_each(sale_after_shopper(), sale + shopper),
        ) by {
            a_sale_left_out_to_a_shopper_lacks_another_key(
                item_rows,
                all_tables,
                given,
                sale,
                shopper,
            );
        }
        join_loses_no_other_rows(
            to_shoppers,
            (sales, sale_rows, is_left_out, sale_types@),
            (shoppers, shopper_rows, key_type@),
            is_shopper_of_sale(),
            sale_after_shopper(),
            lacks_three,
            to_shoppers_types@,
        );
    }
    assert(sends_all_but(to_shoppers, to_shoppers_rows, lacks_three, to_shoppers_types@));
    assert(to_shoppers_types@ =~= types_of_sales_to_shoppers());
    to_shoppers
}

/// Of the sales to the kinds of shoppers, those on the days of the year: the plan's second
/// join. A sale that has no promotion that is asked for or is of none of the items can be
/// missing.
fn keep_sales_in_year(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    to_shoppers: RecordBatchOperatorSpec,
    days: RecordBatchOperatorSpec,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(given): Ghost<Row>,
) -> (in_year: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        to_shoppers.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, days_of_year(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_all_but(
            to_shoppers,
            sales_to_shoppers(rows_of_tables(tables@), given),
            lacks_day_promotion_or_item(item_rows, rows_of_tables(tables@), given),
            types_of_sales_to_shoppers(),
        ),
    ensures
        in_year.worker_count() == worker_count(*dispatcher),
        sends_all_but(
            in_year,
            sales_in_year(rows_of_tables(tables@), given),
            lacks_promotion_or_item(item_rows, rows_of_tables(tables@), given),
            types_of_sales_in_year(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost day_rows = days_of_year(all_tables, given);
    let ghost to_shoppers_rows = sales_to_shoppers(all_tables, given);
    let ghost lacks_three = lacks_day_promotion_or_item(item_rows, all_tables, given);
    let key_type = vec![Type::Int32];
    assert(key_type@ =~= seq![Type::Int32]);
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
    assert(to_shoppers_types@ =~= types_of_sales_to_shoppers());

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
    let ghost lacks_two = lacks_promotion_or_item(item_rows, all_tables, given);
    proof {
        assert forall|sale: Row, day: Row|
            #![trigger to_shoppers_rows.count(sale), day_rows.count(day)]
            to_shoppers_rows.count(sale) > 0 && lacks_three(sale) && day_rows.count(day) > 0
                && passes_all(is_day_of_sale(), sale + day) implies lacks_two(
            evaluate_each(sale_after_day(), sale + day),
        ) by {
            a_sale_on_a_day_lacks_promotion_or_item(item_rows, all_tables, given, sale, day);
        }
        join_loses_no_other_rows(
            in_year,
            (to_shoppers, to_shoppers_rows, lacks_three, to_shoppers_types@),
            (days, day_rows, key_type@),
            is_day_of_sale(),
            sale_after_day(),
            lacks_two,
            in_year_types@,
        );
    }
    assert(sends_all_but(in_year, in_year_rows, lacks_two, in_year_types@));
    assert(in_year_types@ =~= types_of_sales_in_year());
    in_year
}

/// Of the sales in the year, those with one of the promotions: the plan's third join. A sale
/// of none of the items can be missing.
fn keep_promoted_sales(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    in_year: RecordBatchOperatorSpec,
    promotions: RecordBatchOperatorSpec,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(given): Ghost<Row>,
) -> (promoted: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        in_year.worker_count() == worker_count(*dispatcher),
        promotions.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            promotions,
            wanted_promotions(rows_of_tables(tables@), given),
            seq![Type::Int32],
        ),
        sends_all_but(
            in_year,
            sales_in_year(rows_of_tables(tables@), given),
            lacks_promotion_or_item(item_rows, rows_of_tables(tables@), given),
            types_of_sales_in_year(),
        ),
    ensures
        promoted.worker_count() == worker_count(*dispatcher),
        sends_all_but(
            promoted,
            promoted_sales(rows_of_tables(tables@), given),
            lacks_item(item_rows),
            types_of_promoted(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost promotion_rows = wanted_promotions(all_tables, given);
    let ghost in_year_rows = sales_in_year(all_tables, given);
    let ghost lacks_two = lacks_promotion_or_item(item_rows, all_tables, given);
    let key_type = vec![Type::Int32];
    assert(key_type@ =~= seq![Type::Int32]);
    let in_year_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    assert(in_year_types@ =~= types_of_sales_in_year());

    // Of these, the sales with one of the promotions.
    let (keys, keys_of_promotions) = (vec![1], vec![0]);
    let (kept, kept_of_promotions) = (vec![0, 2, 3, 4, 5], vec![0]);
    let promoted_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 7, keys_of_promotions@) =~= is_promotion_of_sale());
        assert(joined_columns(kept@, 7, kept_of_promotions@) =~= sale_after_promotion());
        assert(pick_columns(in_year_types@, kept@) + pick_columns(key_type@, kept_of_promotions@)
            =~= promoted_types@);
    }
    let promoted = join_on_equal_columns(
        in_year,
        promotions,
        (&in_year_types, &key_type),
        (keys, keys_of_promotions),
        (kept, kept_of_promotions),
    );
    let ghost promoted_rows = promoted_sales(all_tables, given);
    let ghost lacks_one = lacks_item(item_rows);
    proof {
        assert forall|sale: Row, promotion: Row|
            #![trigger in_year_rows.count(sale), promotion_rows.count(promotion)]
            in_year_rows.count(sale) > 0 && lacks_two(sale) && promotion_rows.count(promotion) > 0
                && passes_all(is_promotion_of_sale(), sale + promotion) implies lacks_one(
            evaluate_each(sale_after_promotion(), sale + promotion),
        ) by {
            a_sale_with_a_promotion_lacks_item(item_rows, all_tables, given, sale, promotion);
        }
        join_loses_no_other_rows(
            promoted,
            (in_year, in_year_rows, lacks_two, in_year_types@),
            (promotions, promotion_rows, key_type@),
            is_promotion_of_sale(),
            sale_after_promotion(),
            lacks_one,
            promoted_types@,
        );
    }
    assert(promoted_types@ =~= types_of_promoted());
    promoted
}

/// The averages of the four amounts for each id of the items that `items` sends: the plan from
/// its scan of the sales to its averages, for these items. The scan only sends the sales of
/// these items, so it reads little when they are few, and nothing when there are none.
fn find_averages(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (days, day_keys): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    (shoppers, shopper_keys): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    (promotions, promotion_keys): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    items: RecordBatchOperatorSpec,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(given): Ghost<Row>,
) -> (averages: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        items.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        day_keys.worker_count() == worker_count(*dispatcher),
        shoppers.worker_count() == worker_count(*dispatcher),
        shopper_keys.worker_count() == worker_count(*dispatcher),
        promotions.worker_count() == worker_count(*dispatcher),
        promotion_keys.worker_count() == worker_count(*dispatcher),
        sends_exactly(items, item_rows, seq![Type::Int32, Type::Utf8]),
        all_are_wide(item_rows, 2),
        sends_exactly(days, days_of_year(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(day_keys, days_of_year(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(shoppers, wanted_shoppers(rows_of_tables(tables@), given), seq![Type::Int32]),
        sends_exactly(
            shopper_keys,
            wanted_shoppers(rows_of_tables(tables@), given),
            seq![Type::Int32],
        ),
        sends_exactly(
            promotions,
            wanted_promotions(rows_of_tables(tables@), given),
            seq![Type::Int32],
        ),
        sends_exactly(
            promotion_keys,
            wanted_promotions(rows_of_tables(tables@), given),
            seq![Type::Int32],
        ),
    ensures
        averages.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            averages,
            averages_of(item_rows, rows_of_tables(tables@), given),
            average_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let item_types = vec![Type::Int32, Type::Utf8];
    assert(item_types@ =~= seq![Type::Int32, Type::Utf8]);

    // The items have two readers: their join, and the scan of the sales.
    let (mut item_readers, shared_items) = share_rows(items, 2);
    let ghost both_item_readers = item_readers@;
    let item_keys = item_readers.pop().unwrap();
    let items = item_readers.pop().unwrap();
    assert(item_keys == both_item_readers[1] && items == both_item_readers[0]);
    assert(sends_exactly(items, item_rows, item_types@));
    assert(sends_exactly(item_keys, item_rows, item_types@));

    let to_shoppers = find_sales_to_shoppers(
        dispatcher,
        tables,
        shoppers,
        (item_keys, shopper_keys, day_keys, promotion_keys),
        Ghost(item_rows),
        Ghost(given),
    );
    let in_year = keep_sales_in_year(
        dispatcher,
        tables,
        to_shoppers,
        days,
        Ghost(item_rows),
        Ghost(given),
    );
    let promoted = keep_promoted_sales(
        dispatcher,
        tables,
        in_year,
        promotions,
        Ghost(item_rows),
        Ghost(given),
    );
    let promoted_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    assert(promoted_types@ =~= types_of_promoted());
    let ghost promoted_rows = promoted_sales(all_tables, given);
    let ghost lacks_one = lacks_item(item_rows);

    // The id of the item of each sale. The plan has the items first: they are the side that is
    // kept in memory. A sale of none of the items is joined with none.
    let (keys, keys_of_sales) = (vec![0], vec![0]);
    let (kept, kept_of_sales) = (vec![1], vec![1, 2, 3, 4]);
    let with_id_types = vec![
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(equal_columns(keys@, 2, keys_of_sales@) =~= is_item_of_sale());
        assert(joined_columns(kept@, 2, kept_of_sales@) =~= id_and_amounts());
        assert(pick_columns(item_types@, kept@) + pick_columns(promoted_types@, kept_of_sales@)
            =~= with_id_types@);
    }
    let with_ids = join_keeping_first(
        items,
        promoted,
        (&item_types, &promoted_types),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    let ghost with_id_rows = sales_with_ids_of(item_rows, all_tables, given);
    proof {
        assert forall|item: Row, sale: Row|
            #![trigger item_rows.count(item), promoted_rows.count(sale)]
            promoted_rows.count(sale) > 0 && lacks_one(sale) && item_rows.count(item)
                > 0 implies !passes_all(is_item_of_sale(), item + sale) by {
            a_sale_lacking_item_is_not_joined(item_rows, all_tables, given, item, sale);
        }
        join_with_lost_misses_no_row(
            with_ids,
            (items, item_rows, item_types@),
            (promoted, promoted_rows, lacks_one, promoted_types@),
            is_item_of_sale(),
            id_and_amounts(),
            with_id_types@,
        );
    }
    assert(sends_exactly(with_ids, with_id_rows, with_id_types@));

    // The sums and counts of the sales of each id, and from them the averages.
    let keys = vec![0];
    let sums = vec![
        GroupFunction::Sum(1),
        GroupFunction::Sum(2),
        GroupFunction::Sum(3),
        GroupFunction::Sum(4),
        GroupFunction::Count(1),
        GroupFunction::Count(2),
        GroupFunction::Count(3),
        GroupFunction::Count(4),
    ];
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
        assert(group_functions(sums@, with_id_types@) =~= sums_and_counts());
        assert(group_types(with_id_types@, keys@, sums@) =~= sum_types@);
    }
    let summed = group_rows(with_ids, keys, sums, &with_id_types);
    let ghost sum_rows = sums_of(item_rows, all_tables, given);
    assert(sends_exactly(summed, sum_rows, sum_types@));
    let outputs = vec![
        column(0),
        divide_sum_by_count(1, 5),
        divide_sum_by_count(2, 6),
        divide_sum_by_count(3, 7),
        divide_sum_by_count(4, 8),
    ];
    assert(expression_views(outputs@) =~= id_and_averages());
    let types_of_averages = vec![
        Type::Utf8,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
    ];
    assert(types_of_averages@ =~= average_types());
    let divided = compute_rows(summed, outputs, &sum_types, &types_of_averages);
    let columns = vec![0, 1, 2, 3, 4];
    proof {
        assert(read_columns(columns@) =~= all_five());
        assert(pick_columns(average_types(), columns@) =~= average_types());
    }
    let averages = pick_columns_of(divided, columns, Ghost(average_types()));
    assert(sends_exactly(averages, averages_of(item_rows, all_tables, given), average_types()));
    run_with_source(shared_items, averages)
}

/// The items have two columns, and their ids are texts or NULL.
proof fn items_have_text_ids(tables: &[Arc<ParquetTable>])
    requires
        tables.len() == table_count(),
        forall|table: int, row_group: int, row: int|
            0 <= table < tables.len() && 0 <= row_group < tables[table].rows_by_row_group().len() && 0
                <= row < tables[table].rows_by_row_group()[row_group].len() ==> accepts_row(
                table,
                #[trigger] tables[table].rows_by_row_group()[row_group][row],
            ),
    ensures
        all_have(all_items(rows_of_tables(tables@)), 1, is_text_or_null()),
        all_are_wide(all_items(rows_of_tables(tables@)), 2),
{
    let table = tables[0].rows_by_row_group();
    let holds = |row: Row| 1 < row.len() && is_text_or_null()(row[1]);
    assert forall|row_group: int, i: int|
        0 <= row_group < table.len() && 0 <= i < table[row_group].len() implies holds(
        #[trigger] table[row_group][i],
    ) by {
        assert(accepts_row(0, tables[0].rows_by_row_group()[row_group][i]));
    }
    each_row_is_in_a_row_group(table, holds);
    let rows = rows_of_tables(tables@)[0];
    assert(rows == table_rows(table));
    assert(all_have(rows, 1, is_text_or_null()));
    projected_have(rows, key_and_id(), 1, 1, is_text_or_null());
    projected_are_wide(rows, key_and_id());
}

/// A copy of some bytes.
fn copy_bytes(bytes: &Vec<u8>) -> (copy: Vec<u8>)
    ensures
        copy@ == bytes@,
{
    let mut copy: Vec<u8> = Vec::new();
    for i in 0..bytes.len()
        invariant
            copy@ == bytes@.take(i as int),
    {
        copy.push(bytes[i]);
        assert(bytes@.take(i + 1) =~= bytes@.take(i as int).push(bytes@[i as int]));
    }
    assert(bytes@.take(bytes.len() as int) =~= bytes@);
    copy
}

/// The id that the plan is first run up to, for a table of items with this many row groups.
/// Any id is right: the rows that the query returns are the same, and only the time differs.
///
/// The ids of the data that this function was written for are eight `A`s and then a number in
/// base 16, with the letters `A` to `P` as digits and the lowest digit first, and about two
/// items have each id. So the items with the first ids are those whose numbers end in the most
/// zeros, and the bound is chosen for about three hundred ids: nearly every id has a sale
/// that is asked for, and the query returns a hundred.
fn pick_bound(row_group_count: usize) -> (bound: Vec<u8>) {
    let groups: u64 = if row_group_count > 1_000_000 {
        1_000_000
    } else {
        row_group_count as u64
    };
    let mut with_zeros: u64 = groups * 131_072 / 2;
    let mut zeros: usize = 0;
    while zeros < 7 && with_zeros / 16 >= 300
        invariant
            zeros <= 7,
        decreases 7 - zeros,
    {
        with_zeros = with_zeros / 16;
        zeros += 1;
    }
    let digit: u64 = if with_zeros == 0 || 4_800 / with_zeros > 15 {
        15
    } else {
        4_800 / with_zeros
    };
    let mut bound: Vec<u8> = Vec::new();
    while bound.len() < 8 + zeros
        invariant
            zeros <= 7,
        decreases 8 + zeros - bound.len(),
    {
        bound.push(65);
    }
    bound.push(65 + digit as u8);
    while bound.len() < 16
        decreases 16 - bound.len(),
    {
        bound.push(80);
    }
    bound
}

/// The four readers of a chain that is shared by the two runs of the plan: for each run, one
/// for its join and one for the keys of its scan.
fn share_for_two_runs(chain: RecordBatchOperatorSpec, Ghost(rows): Ghost<Rows>) -> (result: (
    (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    SharedBatches,
))
    requires
        sends_exactly(chain, rows, seq![Type::Int32]),
    ensures
        result.0.0.worker_count() == chain.worker_count(),
        result.0.1.worker_count() == chain.worker_count(),
        result.1.0.worker_count() == chain.worker_count(),
        result.1.1.worker_count() == chain.worker_count(),
        sends_exactly(result.0.0, rows, seq![Type::Int32]),
        sends_exactly(result.0.1, rows, seq![Type::Int32]),
        sends_exactly(result.1.0, rows, seq![Type::Int32]),
        sends_exactly(result.1.1, rows, seq![Type::Int32]),
        result.2.source() == chain,
{
    let (mut readers, shared) = share_rows(chain, 4);
    let ghost all_readers = readers@;
    let fourth = readers.pop().unwrap();
    let third = readers.pop().unwrap();
    let second = readers.pop().unwrap();
    let first = readers.pop().unwrap();
    assert(fourth == all_readers[3] && third == all_readers[2] && second == all_readers[1]
        && first == all_readers[0]);
    ((first, second), (third, fourth), shared)
}

/// The first averages by id, in order: from the items with the first ids if enough ids have a
/// sale that is asked for, and else from all items.
fn find_first_averages(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    row_count: usize,
    offset: usize,
) -> (result: Result<(RecordBatchOperatorSpec, Ghost<Seq<u8>>), UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
        all_are_wide(all_items(rows_of_tables(tables@)), 2),
        row_count + offset <= i64::MAX,
    ensures
        result matches Ok((sorted, bound)) ==> sends_in_order(
            sorted,
            limit(
                sort(
                    rows_to_sort(
                        all_items(rows_of_tables(tables@)),
                        rows_of_tables(tables@),
                        constants.rows()[0],
                        bound@,
                        row_count + offset,
                    ),
                    by_id(),
                ),
                Value::Integer(row_count as int),
                Value::Integer(offset as int),
            ),
            average_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost all_rows = all_items(all_tables);
    let least = row_count + offset;
    assert(accepts_table_types(0, tables[0].column_types()));
    let bound = pick_bound(tables[0].row_groups().len());
    let ghost limit_id = bound@;
    let types_of_averages = vec![
        Type::Utf8,
        Type::Float64,
        Type::Float64,
        Type::Float64,
        Type::Float64,
    ];
    let types_of_items = vec![Type::Int32, Type::Utf8];
    proof {
        assert(types_of_averages@ =~= average_types());
        assert(types_of_items@ =~= seq![Type::Int32, Type::Utf8]);
        assert(!types_of_averages@.contains(Type::Variant));
        assert(!types_of_items@.contains(Type::Variant));
    }

    // The days, kinds of shoppers and promotions that are asked for. Each is read once, for
    // both runs of the plan.
    let all_days = find_days_of_year(dispatcher, constants, tables);
    let (first_days, days_again, shared_days) = share_for_two_runs(
        all_days,
        Ghost(days_of_year(all_tables, given)),
    );
    let all_shoppers = find_wanted_shoppers(dispatcher, constants, tables)?;
    let (first_shoppers, shoppers_again, shared_shoppers) = share_for_two_runs(
        all_shoppers,
        Ghost(wanted_shoppers(all_tables, given)),
    );
    let all_promotions = find_wanted_promotions(dispatcher, constants, tables)?;
    let (first_promotions, promotions_again, shared_promotions) = share_for_two_runs(
        all_promotions,
        Ghost(wanted_promotions(all_tables, given)),
    );

    // The items with the first ids, and the averages of their ids.
    let items = scan_items(dispatcher, tables);
    let conditions = vec![compare(column(1), CompareType::LessEqual, text(copy_bytes(&bound)))];
    assert(expression_views(conditions@) =~= is_within(1, limit_id));
    let first = keep_rows(items, conditions, &types_of_items);
    let ghost first_rows = first_items(all_rows, limit_id);
    assert(sends_exactly(first, first_rows, types_of_items@));
    proof {
        fewer_items_are_wide(all_rows, limit_id, Multiset::empty());
    }
    let found = find_averages(
        dispatcher,
        tables,
        first_days,
        first_shoppers,
        first_promotions,
        first,
        Ghost(first_rows),
        Ghost(given),
    );
    let ghost found_rows = averages_of(first_rows, all_tables, given);
    assert(sends_exactly(found, found_rows, average_types()));

    // Whether enough of them have an id up to the bound: one gate for yes, and one for no.
    let (mut readers, shared_found) = share_rows(found, 2);
    let ghost both_readers = readers@;
    let found_to_pass = readers.pop().unwrap();
    let found_to_count = readers.pop().unwrap();
    assert(found_to_pass == both_readers[1] && found_to_count == both_readers[0]);
    let counted = count_first_rows(
        found_to_count,
        copy_bytes(&bound),
        &types_of_averages,
        Ghost(found_rows),
    );
    let ghost count_rows = count_of(filter(found_rows, is_within(0, limit_id)));
    let (mut readers, shared_count) = share_rows(counted, 2);
    let ghost both_readers = readers@;
    let count_for_too_few = readers.pop().unwrap();
    let count_for_enough = readers.pop().unwrap();
    assert(count_for_too_few == both_readers[1] && count_for_enough == both_readers[0]);
    let enough = create_gate(count_for_enough, least, true, Ghost(count_rows));
    let too_few = create_gate(count_for_too_few, least, false, Ghost(count_rows));
    let ghost enough_rows = gate_for(found_rows, limit_id, least as int, true);
    let ghost too_few_rows = gate_for(found_rows, limit_id, least as int, false);
    assert(sends_exactly(enough, enough_rows, mark_types()));
    assert(sends_exactly(too_few, too_few_rows, mark_types()));
    let (mut readers, shared_gate) = share_rows(too_few, 2);
    let ghost both_readers = readers@;
    let gate_of_rows = readers.pop().unwrap();
    let gate_of_items = readers.pop().unwrap();
    assert(gate_of_rows == both_readers[1] && gate_of_items == both_readers[0]);

    // The rows that were found, if they are enough.
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        column(4),
        constant(ExecValue::Integer(0)),
    ];
    let kept = vec![0, 1, 2, 3, 4];
    proof {
        assert(read_columns(kept@) =~= all_five());
        assert(expression_views(outputs@) =~= with_mark(all_five()));
    }
    let passed = let_through_gate(
        found_to_pass,
        enough,
        &types_of_averages,
        outputs,
        kept,
        Ghost(found_rows),
        Ghost(enough_rows),
    );

    // The plan for all items, if they are too few. It reads no sale otherwise.
    let all_items = scan_items(dispatcher, tables);
    let outputs = vec![column(0), column(1), constant(ExecValue::Integer(0))];
    let kept = vec![0, 1];
    proof {
        assert(read_columns(kept@) =~= two_columns());
        assert(expression_views(outputs@) =~= with_mark(two_columns()));
    }
    let again = let_through_gate(
        all_items,
        gate_of_items,
        &types_of_items,
        outputs,
        kept,
        Ghost(all_rows),
        Ghost(too_few_rows),
    );
    let ghost again_rows = items_to_read_again(all_rows, all_tables, given, limit_id, least as int);
    assert(sends_exactly(again, again_rows, types_of_items@));
    proof {
        fewer_items_are_wide(all_rows, limit_id, too_few_rows);
    }
    let found_again = find_averages(
        dispatcher,
        tables,
        days_again,
        shoppers_again,
        promotions_again,
        again,
        Ghost(again_rows),
        Ghost(given),
    );
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        column(4),
        constant(ExecValue::Integer(0)),
    ];
    let kept = vec![0, 1, 2, 3, 4];
    proof {
        assert(read_columns(kept@) =~= all_five());
        assert(expression_views(outputs@) =~= with_mark(all_five()));
    }
    let passed_again = let_through_gate(
        found_again,
        gate_of_rows,
        &types_of_averages,
        outputs,
        kept,
        Ghost(averages_of(again_rows, all_tables, given)),
        Ghost(too_few_rows),
    );

    // Both together are the rows to sort: one of the two has no rows.
    let both = unite_rows(passed, passed_again, &types_of_averages);
    assert(sends_exactly(
        both,
        rows_to_sort(all_rows, all_tables, given, limit_id, least as int),
        average_types(),
    ));
    let order = vec![OrderBy::new(0, false, false)];
    assert(sort_keys(order@) =~= by_id());
    let sorted = sort_and_limit_rows(both, order, row_count, offset, Ghost(average_types()));
    let with_gate = run_with_source(shared_gate, sorted);
    let with_count = run_with_source(shared_count, with_gate);
    let with_found = run_with_source(shared_found, with_count);
    let with_promotions = run_with_source(shared_promotions, with_found);
    let with_shoppers = run_with_source(shared_shoppers, with_promotions);
    Ok((run_with_source(shared_days, with_shoppers), Ghost(limit_id)))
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
    let ghost all_rows = all_items(all_tables);
    let ghost plan = plan_answers(all_tables, given, functions@);
    proof {
        plan_is_first_averages(all_tables, given, functions@);
        items_have_text_ids(tables);
    }
    let row_count = read_count_constant(constants, 6);
    let offset = read_count_constant(constants, 7);
    if offset > i64::MAX as usize - row_count {
        return fail_plan(dispatcher, "the limit and the offset are too large together");
    }
    let (sorted, bound) = match find_first_averages(dispatcher, constants, tables, row_count, offset) {
        Ok(found) => found,
        Err(_) => {
            return fail_plan(dispatcher, "a constant of the query cannot be read");
        },
    };
    let ghost found_answers = limit(
        sort(rows_to_sort(all_rows, all_tables, given, bound@, row_count + offset), by_id()),
        Value::Integer(row_count as int),
        Value::Integer(offset as int),
    );
    let answer = return_in_order(sorted, Ghost(found_answers), Ghost(average_types()));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(sent, plan) by {
            let output = choose|output: Seq<Row>| #[trigger]
                arrive_in_order(sent, output) && found_answers(output);
            sorted_rows_give_the_answer(
                all_rows,
                all_tables,
                given,
                bound@,
                row_count as int,
                offset as int,
                output,
            );
            assert(plan(output));
        }
    }
    answer
}

} // verus!
