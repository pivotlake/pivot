//! The chain that runs in place of the plan: every step of the plan, one after the other.

mod kit_bound;
mod kit_expression;
mod kit_filter;
mod kit_group;
mod kit_join;
mod kit_join_order;
mod kit_join_sides;
mod kit_order;
mod kit_pick;
mod kit_rows;
mod kit_scalar;
mod kit_scan;
mod kit_value;
mod plan_parts;

use self::kit_expression::{column, compare, constant, expression_views};
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_order::projected_rows_have_all_columns;
use self::kit_join_sides::join_keeping_first;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scan::scan_rows;
use self::kit_value::{read_count_constant, read_int32_constant};
use self::plan_parts::{
    brand_day_and_price, brand_price_and_year, by_year_sum_and_brand, day_item_and_price,
    days_of_month, has_manager, is_day_of_sale, is_in_month, is_item_of_sale, items_of_manager,
    key_and_brand, key_and_year, key_manager_and_brand, key_month_and_year, largest_sums,
    sales_in_month, sales_of_items, sum_of_prices, sums_of_brands, year_and_brand,
    year_brand_and_sum,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain};
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::CompareType;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{filter, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is the largest sums of the brands.
proof fn plan_is_largest_sums(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == largest_sums(tables, constants),
{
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
        plan_is_largest_sums(all_tables, given, functions@);
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let manager = read_int32_constant(constants, 0);
    let month = read_int32_constant(constants, 1);
    let year = read_int32_constant(constants, 2);
    let row_count = read_count_constant(constants, 3);
    let offset = read_count_constant(constants, 4);

    // The items of the manager, with their brand.
    let columns = vec![0, 20, 8, 7];
    let types = vec![Type::Int32, Type::Int32, Type::Utf8, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_manager_and_brand());
        assert(pick_columns(tables[0].column_types(), columns@) =~= types@);
    }
    let all_items = scan_rows(dispatcher, &tables[0], columns);
    let conditions = vec![compare(column(1), CompareType::Equal, constant(manager))];
    assert(expression_views(conditions@) =~= has_manager(given));
    let kept_items = keep_rows(all_items, conditions, &types);
    let columns = vec![0, 2, 3];
    let item_types = vec![Type::Int32, Type::Utf8, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_and_brand());
        assert(pick_columns(types@, columns@) =~= item_types@);
    }
    let items = pick_columns_of(kept_items, columns, Ghost(types@));
    let ghost item_rows = items_of_manager(all_tables, given);
    assert(sends_exactly(items, item_rows, item_types@));

    // Their sales. The plan has the items first: they are the side that is kept in memory.
    let columns = vec![0, 2, 15];
    let sale_types = vec![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }];
    proof {
        assert(read_columns(columns@) =~= day_item_and_price());
        assert(pick_columns(tables[1].column_types(), columns@) =~= sale_types@);
    }
    let sales = scan_rows(dispatcher, &tables[1], columns);
    let ghost sale_rows = project(all_tables[1], day_item_and_price());
    let (keys, keys_of_sales) = (vec![0], vec![1]);
    let (kept, kept_of_sales) = (vec![1, 2], vec![0, 2]);
    let sold_types = vec![
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(equal_columns(keys@, 3, keys_of_sales@) =~= is_item_of_sale());
        assert(joined_columns(kept@, 3, kept_of_sales@) =~= brand_day_and_price());
        assert(pick_columns(item_types@, kept@) + pick_columns(sale_types@, kept_of_sales@)
            =~= sold_types@);
        projected_rows_have_all_columns(
            filter(project(all_tables[0], key_manager_and_brand()), has_manager(given)),
            key_and_brand(),
        );
        projected_rows_have_all_columns(all_tables[1], day_item_and_price());
    }
    let sold = join_keeping_first(
        items,
        sales,
        (&item_types, &sale_types),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    let ghost sold_rows = sales_of_items(all_tables, given);
    assert(sends_exactly(sold, sold_rows, sold_types@));

    // The days of the month, and the sales on them.
    let columns = vec![0, 8, 6];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_month_and_year());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[2], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, constant(month)),
        compare(column(2), CompareType::Equal, constant(year)),
    ];
    assert(expression_views(conditions@) =~= is_in_month(given));
    let kept_days = keep_rows(all_days, conditions, &types);
    let columns = vec![0, 2];
    let day_types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_and_year());
        assert(pick_columns(types@, columns@) =~= day_types@);
    }
    let days = pick_columns_of(kept_days, columns, Ghost(types@));
    let ghost day_rows = days_of_month(all_tables, given);
    assert(sends_exactly(days, day_rows, day_types@));
    let (keys, keys_of_days) = (vec![2], vec![0]);
    let (kept, kept_of_days) = (vec![0, 1, 3], vec![1]);
    let in_month_types = vec![
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 4, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 4, kept_of_days@) =~= brand_price_and_year());
        assert(pick_columns(sold_types@, kept@) + pick_columns(day_types@, kept_of_days@)
            =~= in_month_types@);
    }
    let in_month = join_on_equal_columns(
        sold,
        days,
        (&sold_types, &day_types),
        (keys, keys_of_days),
        (kept, kept_of_days),
    );
    let ghost in_month_rows = sales_in_month(all_tables, given);
    assert(sends_exactly(in_month, in_month_rows, in_month_types@));

    // The sum of the prices of each year and brand.
    let keys = vec![3, 0, 1];
    let sums = vec![GroupFunction::Sum(2)];
    let ghost sum_types = seq![
        Type::Int32,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(read_columns(keys@) =~= year_and_brand());
        assert(group_functions(sums@, in_month_types@) =~= sum_of_prices());
        assert(group_types(in_month_types@, keys@, sums@) =~= sum_types);
    }
    let groups = group_rows(in_month, keys, sums, &in_month_types);
    let ghost group_rows = aggregate(in_month_rows, year_and_brand(), sum_of_prices());
    assert(sends_exactly(groups, group_rows, sum_types));
    let columns = vec![0, 2, 1, 3];
    let ghost brand_types = seq![
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(read_columns(columns@) =~= year_brand_and_sum());
        assert(pick_columns(sum_types, columns@) =~= brand_types);
    }
    let brands = pick_columns_of(groups, columns, Ghost(sum_types));
    let ghost brand_rows = sums_of_brands(all_tables, given);
    assert(sends_exactly(brands, brand_rows, brand_types));

    // The brands with the largest sums.
    let order = vec![
        OrderBy::new(0, false, false),
        OrderBy::new(3, true, false),
        OrderBy::new(1, false, false),
    ];
    assert(sort_keys(order@) =~= by_year_sum_and_brand());
    let sorted = sort_and_limit_rows(brands, order, row_count, offset, Ghost(brand_types));
    let ghost answers = limit(sort(brand_rows, by_year_sum_and_brand()), given[3], given[4]);
    assert(sends_in_order(sorted, answers, brand_types));
    return_in_order(sorted, Ghost(answers), Ghost(brand_types))
}

} // verus!
