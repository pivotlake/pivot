//! The chain that runs in place of the plan: every step of the plan, one after the other. In
//! place of the plan's scan of all sales there is a scan that only sends the sales on a day of
//! the month and of an item of the manager, which is all that the two joins keep. The days and
//! the items are read once: the scan takes its keys from them, and the joins their rows.

mod kit_bound;
mod kit_distinct_keys;
mod kit_expression;
mod kit_filter;
mod kit_group;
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

use self::kit_expression::{column, compare, constant, expression_views};
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_sides::join_keeping_first;
use self::kit_lost_rows::{join_misses_no_row, join_with_lost_loses_no_other_rows, sends_all_but};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_value::{read_count_constant, read_int32_constant};
use self::page_key_chains::{are_equal, is_equal_to_a_key};
use self::page_select_for_plan::{
    equal_values_have_a_key, has_key_of_no_row, select_rows_with_keys,
};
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
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::facts::projected_rows::projected_row_has_a_source;
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{CompareType, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is the largest sums of the brands.
proof fn plan_is_largest_sums(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == largest_sums(tables, constants),
{
}

/// The types of the key, the brand and the number of the brand of an item.
pub open spec fn types_of_items() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Int32]
}

/// The types of the key and the year of a day.
pub open spec fn types_of_days() -> Seq<Type> {
    seq![Type::Int32, Type::Int32]
}

/// The items of the manager, with their brand.
fn read_items_of_manager(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (items: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        accepts_table_types(0, tables[0].column_types()),
    ensures
        items.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            items,
            items_of_manager(rows_of_tables(tables@), constants.rows()[0]),
            types_of_items(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
    let manager = read_int32_constant(constants, 0);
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
    proof {
        assert(read_columns(columns@) =~= key_and_brand());
        assert(pick_columns(types@, columns@) =~= types_of_items());
    }
    pick_columns_of(kept_items, columns, Ghost(types@))
}

/// The days of the month, with their year.
fn read_days_of_month(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (days: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        accepts_table_types(2, tables[2].column_types()),
    ensures
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            days,
            days_of_month(rows_of_tables(tables@), constants.rows()[0]),
            types_of_days(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
    let month = read_int32_constant(constants, 1);
    let year = read_int32_constant(constants, 2);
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
    proof {
        assert(read_columns(columns@) =~= key_and_year());
        assert(pick_columns(types@, columns@) =~= types_of_days());
    }
    pick_columns_of(kept_days, columns, Ghost(types@))
}

/// A sale that the scan leaves out, and that is of one of the items, is on none of the days:
/// the row that the first join makes of it has a day that is equal to the key of no day.
proof fn a_sale_left_out_is_on_no_day(tables: Seq<Rows>, constants: Row, item: Row, sale: Row)
    requires
        items_of_manager(tables, constants).count(item) > 0,
        project(tables[1], day_item_and_price()).count(sale) > 0,
        has_key_of_no_row(
            seq![items_of_manager(tables, constants), days_of_month(tables, constants)],
            seq![0usize, 0usize],
            seq![1usize, 0usize],
        )(sale),
        passes_all(is_item_of_sale(), item + sale),
    ensures
        !is_equal_to_a_key(
            evaluate_each(brand_day_and_price(), item + sale)[2],
            days_of_month(tables, constants),
            0,
        ),
{
    let item_rows = items_of_manager(tables, constants);
    let key_rows = seq![item_rows, days_of_month(tables, constants)];
    projected_row_has_a_source(
        filter(project(tables[0], key_manager_and_brand()), has_manager(constants)),
        key_and_brand(),
        item,
    );
    projected_row_has_a_source(tables[1], day_item_and_price(), sale);
    let pair = item + sale;
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(is_item_of_sale()[0], pair) == Value::Boolean(true));
    assert(are_equal(item[0], sale[1]));
    equal_values_have_a_key(item_rows, 0, item, sale[1]);
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            sale[seq![1usize, 0usize][f] as int],
            #[trigger] key_rows[f],
            seq![0usize, 0usize][f] as int,
        );
    assert(f == 1);
    assert(evaluate_each(brand_day_and_price(), pair)[2] == sale[0]);
}

/// A sale of an item whose day is equal to the key of no day is not joined with any day.
proof fn a_sale_on_no_day_is_not_joined(tables: Seq<Rows>, constants: Row, sold: Row, day: Row)
    requires
        sales_of_items(tables, constants).count(sold) > 0,
        days_of_month(tables, constants).count(day) > 0,
        !is_equal_to_a_key(sold[2], days_of_month(tables, constants), 0),
    ensures
        !passes_all(is_day_of_sale(), sold + day),
{
    let day_rows = days_of_month(tables, constants);
    if passes_all(is_day_of_sale(), sold + day) {
        projected_row_has_a_source(
            filter(
                product(
                    items_of_manager(tables, constants),
                    project(tables[1], day_item_and_price()),
                ),
                is_item_of_sale(),
            ),
            brand_day_and_price(),
            sold,
        );
        projected_row_has_a_source(
            filter(project(tables[2], key_month_and_year()), is_in_month(constants)),
            key_and_year(),
            day,
        );
        let pair = sold + day;
        reveal_with_fuel(evaluate, 2);
        assert(evaluate(is_day_of_sale()[0], pair) == Value::Boolean(true));
        assert(are_equal(day[0], sold[2]));
        equal_values_have_a_key(day_rows, 0, day, sold[2]);
    }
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
    let row_count = read_count_constant(constants, 3);
    let offset = read_count_constant(constants, 4);

    // The items of the manager and the days of the month. Each is read once and has two
    // readers: one for its join, and one for the scan of the sales, which only sends the sales
    // that have a key of both.
    let item_types = vec![Type::Int32, Type::Utf8, Type::Int32];
    let day_types = vec![Type::Int32, Type::Int32];
    assert(item_types@ =~= types_of_items());
    assert(day_types@ =~= types_of_days());
    let ghost item_rows = items_of_manager(all_tables, given);
    let ghost day_rows = days_of_month(all_tables, given);
    let all_items = read_items_of_manager(dispatcher, constants, tables);
    let (mut item_readers, shared_items) = share_rows(all_items, 2);
    let ghost both_item_readers = item_readers@;
    let item_keys = item_readers.pop().unwrap();
    let items = item_readers.pop().unwrap();
    assert(item_keys == both_item_readers[1] && items == both_item_readers[0]);
    assert(sends_exactly(items, item_rows, types_of_items()));
    assert(sends_exactly(item_keys, item_rows, types_of_items()));
    let all_days = read_days_of_month(dispatcher, constants, tables);
    let (mut day_readers, shared_days) = share_rows(all_days, 2);
    let ghost both_day_readers = day_readers@;
    let day_keys = day_readers.pop().unwrap();
    let days = day_readers.pop().unwrap();
    assert(day_keys == both_day_readers[1] && days == both_day_readers[0]);
    assert(sends_exactly(days, day_rows, types_of_days()));
    assert(sends_exactly(day_keys, day_rows, types_of_days()));

    // The sales. The items come first of the two filters: fewer rows pass them. The sales are
    // stored by their day, so the days leave out the row groups of other months as a whole.
    let columns = vec![0, 2, 15];
    let sale_types = vec![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }];
    proof {
        assert(read_columns(columns@) =~= day_item_and_price());
        assert(pick_columns(tables[1].column_types(), columns@) =~= sale_types@);
    }
    let ghost key_rows = seq![item_rows, day_rows];
    let ghost key_types = seq![item_types@, day_types@];
    let ghost key_chains = seq![item_keys, day_keys];
    let chains_with_keys = vec![item_keys, day_keys];
    let (key_columns, filter_columns) = (vec![0, 0], vec![1, 0]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize]);
        assert(filter_columns@ =~= seq![1usize, 0usize]);
    }
    let sales = select_rows_with_keys(
        dispatcher,
        &tables[1],
        columns,
        &sale_types,
        chains_with_keys,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let ghost sale_rows = project(all_tables[1], day_item_and_price());
    let ghost is_left_out = has_key_of_no_row(key_rows, seq![0usize, 0usize], seq![1usize, 0usize]);
    assert(sends_all_but(sales, sale_rows, is_left_out, sale_types@));

    // The sales of the items. The plan has the items first: they are the side that is kept in
    // memory.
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
    }
    let sold = join_keeping_first(
        items,
        sales,
        (&item_types, &sale_types),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    );
    let ghost sold_rows = sales_of_items(all_tables, given);
    let ghost is_on_no_day = |row: Row| !is_equal_to_a_key(row[2], day_rows, 0);
    proof {
        assert forall|item: Row, sale: Row|
            #![trigger item_rows.count(item), sale_rows.count(sale)]
            sale_rows.count(sale) > 0 && is_left_out(sale) && item_rows.count(item) > 0 && passes_all(
                is_item_of_sale(),
                item + sale,
            ) implies is_on_no_day(evaluate_each(brand_day_and_price(), item + sale)) by {
            a_sale_left_out_is_on_no_day(all_tables, given, item, sale);
        }
        join_with_lost_loses_no_other_rows(
            sold,
            (items, item_rows, item_types@),
            (sales, sale_rows, is_left_out, sale_types@),
            is_item_of_sale(),
            brand_day_and_price(),
            is_on_no_day,
            sold_types@,
        );
    }
    assert(sends_all_but(sold, sold_rows, is_on_no_day, sold_types@));

    // The sales on the days of the month.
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
    proof {
        assert forall|sold_row: Row, day: Row|
            #![trigger sold_rows.count(sold_row), day_rows.count(day)]
            sold_rows.count(sold_row) > 0 && is_on_no_day(sold_row) && day_rows.count(day) > 0 implies !passes_all(
            is_day_of_sale(),
            sold_row + day,
        ) by {
            a_sale_on_no_day_is_not_joined(all_tables, given, sold_row, day);
        }
        join_misses_no_row(
            in_month,
            (sold, sold_rows, is_on_no_day, sold_types@),
            (days, day_rows, day_types@),
            is_day_of_sale(),
            brand_price_and_year(),
            in_month_types@,
        );
    }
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
    // The whole plan runs with the items and the days that its readers take their rows from.
    let with_days = run_with_source(shared_days, sorted);
    let whole = run_with_source(shared_items, with_days);
    return_in_order(whole, Ghost(answers), Ghost(brand_types))
}

} // verus!
