//! The chain that runs in place of the plan. The plan joins every sale of the days with its item
//! and adds up by five columns of the item, four of them texts. Here the sales are added up by
//! the key of the item, a number, and only one row for each item is joined and grouped by its
//! columns (`early_sums.rs` has the proof). The scan of the sales leaves out those of items of
//! other categories. The sum of each class and the order are pivot's own steps.

mod class_sums;
mod early_sums;
mod joined_sources;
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
mod sums_of_sales;

use self::class_sums::{add_class_sums, sort_sent_rows, types_of_sums};
use self::early_sums::{first_column, is_key_after, sum_of, totals_by_key};
use self::kit_compute::compute_rows;
use self::kit_distinct_keys::{has_each_key_once, rows_with_a_key, scanned_numbers_are_numbers};
use self::kit_expression::{
    arithmetic, cast, column, compare, expression_views, or, read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_joined_keys::projected_row_has_all_columns;
use self::kit_order::sort_keys;
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::ExecNumberType;
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::page_key_chains::is_equal_to_a_key;
use self::page_select_for_plan::{
    has_key_of_no_row, rows_with_keys, select_rows_with_distinct_keys,
};
use self::plan_parts::*;
use self::sums_of_sales::{
    are_items, are_sales, has_an_item, item_and_total, sale_and_its_day,
    sales_are_kept_before_or_after, sales_with_a_day_are_joined, sums_need_the_totals_of_wanted_sales,
    wanted_sales,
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
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::query::{
    arrive_in_order, is_an_answer, rows_of_tables, rows_of_workers, table_rows,
};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::CompareType;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{filter, holds_for_one_of, project, read_columns};
use sql_semantics::sql::order::sort;
use sql_semantics::sql::value::{Row, Rows};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The types of an item: the key, the category, the id, the description, the class, the price.
spec fn types_of_items() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
    ]
}

/// The types of a sale of the days: the item, the price and the day.
spec fn types_of_priced_sales() -> Seq<Type> {
    seq![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32]
}

spec fn types_of_answer() -> Seq<Type> {
    types_of_sums().push(Type::Float64)
}

spec fn is_table_of_sales(table: &ParquetTable) -> bool {
    &&& table.column_types().len() > 15
    &&& table.column_types()[0] == Type::Int32
    &&& table.column_types()[2] == Type::Int32
    &&& table.column_types()[15] == (Type::Decimal { precision: 7, scale: 2 })
}

/// The item, the day and the price of every sale of a table.
spec fn all_sales(table: &ParquetTable) -> Rows {
    project(table_rows(table.rows_by_row_group()), sale_columns())
}

/// The items of the three categories.
fn find_listed_items(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        accepts_table_types(0, tables[0].column_types()),
    ensures
        result matches Ok(items) ==> {
            &&& items.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                items,
                listed_items(rows_of_tables(tables@)[0], constants.rows()[0]),
                types_of_items(),
            )
            &&& are_items(listed_items(rows_of_tables(tables@)[0], constants.rows()[0]))
        },
{
    let ghost given = constants.rows()[0];
    let ghost item_rows = listed_items(rows_of_tables(tables@)[0], given);
    let columns = vec![0, 12, 1, 4, 10, 5];
    let types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    let ghost table_types = tables[0].column_types();
    let ghost read_from = columns@;
    proof {
        assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
        assert(types@ =~= types_of_items());
        assert(read_columns(columns@) =~= item_columns());
        assert(pick_columns(table_types, columns@) =~= types@);
        assert forall|item: Row| #[trigger] item_rows.count(item) > 0 implies item.len() == 6
            && is_null_or::<i32>(item, 0) by {
            scanned_numbers_are_numbers(&*tables[0], read_from, item);
            assert(table_types[read_from[0] as int] == Type::Int32);
        }
    }
    let all_items = scan_rows(dispatcher, &tables[0], columns);
    let categories = vec![
        compare(column(1), CompareType::Equal, read_constant(constants, 0, &Type::Utf8)?),
        compare(column(1), CompareType::Equal, read_constant(constants, 1, &Type::Utf8)?),
        compare(column(1), CompareType::Equal, read_constant(constants, 2, &Type::Utf8)?),
    ];
    assert(expression_views(categories@) =~= seq![
        is_category(given[0]),
        is_category(given[1]),
        is_category(given[2]),
    ]);
    let conditions = vec![or(categories)];
    assert(expression_views(conditions@) =~= is_of_category(given));
    Ok(keep_rows(all_items, conditions, &types))
}

/// The keys of the days between the two dates.
fn find_days(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        accepts_table_types(2, tables[2].column_types()),
    ensures
        result matches Ok(days) ==> {
            &&& days.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                days,
                days_between(rows_of_tables(tables@)[2], constants.rows()[0]),
                seq![Type::Int32],
            )
        },
{
    let ghost given = constants.rows()[0];
    assert(rows_of_tables(tables@)[2] == table_rows(tables[2].rows_by_row_group()));
    let columns = vec![0, 2];
    let types = vec![Type::Int32, Type::Date];
    proof {
        assert(read_columns(columns@) =~= key_and_date());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[2], columns);
    let conditions = vec![
        compare(column(1), CompareType::GreaterEqual, read_constant(constants, 3, &Type::Date)?),
        compare(column(1), CompareType::LessEqual, read_constant(constants, 4, &Type::Date)?),
    ];
    assert(expression_views(conditions@) =~= is_between(given));
    let kept = keep_rows(all_days, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= first_column());
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32]);
    }
    Ok(pick_columns_of(kept, columns, Ghost(types@)))
}

/// The sales of the listed items on the days: the item, the price and the day. The scan also
/// checks that each day is there once, so the plan's join with the days would change nothing.
fn find_wanted_sales(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    items: RecordBatchOperatorSpec,
    days: RecordBatchOperatorSpec,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(day_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        is_table_of_sales(&**table),
        items.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(items, item_rows, types_of_items()),
        sends_exactly(days, day_rows, seq![Type::Int32]),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        are_sales(all_sales(&**table)),
        sends_exactly(
            sales,
            wanted_sales(item_rows, all_sales(&**table), day_rows),
            types_of_priced_sales(),
        ),
{
    let ghost all = all_sales(&**table);
    let columns = vec![2, 0, 15];
    let types = vec![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }];
    let ghost table_types = table.column_types();
    let ghost read_from = columns@;
    proof {
        assert(read_columns(columns@) =~= sale_columns());
        assert(pick_columns(table.column_types(), columns@) =~= types@);
        assert forall|sale: Row| #[trigger] all.count(sale) > 0 implies sale.len() == 3
            && is_null_or::<i32>(sale, 0) && is_null_or::<i32>(sale, 1) by {
            scanned_numbers_are_numbers(&**table, read_from, sale);
            assert(table_types[read_from[0] as int] == Type::Int32);
            assert(table_types[read_from[1] as int] == Type::Int32);
        }
    }
    let ghost key_rows = seq![item_rows, day_rows];
    let ghost key_types = seq![types_of_items(), seq![Type::Int32]];
    let ghost key_chains = seq![items, days];
    let chains_with_keys = vec![items, days];
    let (key_columns, filter_columns) = (vec![0, 0], vec![0, 1]);
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize]);
        assert(filter_columns@ =~= seq![0usize, 1usize]);
    }
    let distinct_keys = vec![false, true];
    let on_days = select_rows_with_distinct_keys(
        dispatcher,
        table,
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        distinct_keys,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let columns = vec![0, 2, 1];
    proof {
        assert(read_columns(columns@) =~= sale_and_its_day());
        assert(pick_columns(types@, columns@) =~= types_of_priced_sales());
    }
    let sales = pick_columns_of(on_days, columns, Ghost(types@));
    proof {
        let kept = rows_with_keys(all, key_rows, seq![0usize, 0usize], seq![0usize, 1usize]);
        assert(sends_exactly(sales, project(kept, sale_and_its_day()), types_of_priced_sales()));
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sales.can_send(sent, true) implies rows_of_workers(sent) == wanted_sales(
            item_rows,
            all,
            day_rows,
        ) by {
            let scanned = choose|scanned: Seq<Seq<RecordBatch>>| #[trigger]
                on_days.can_send(scanned, true);
            assert(on_days.can_send(scanned, true));
            assert(has_each_key_once(key_rows[1], 0));
            sales_with_a_day_are_joined(all, day_rows);
            let with_day = rows_with_a_key(all, 1, day_rows, 0);
            sales_are_kept_before_or_after(item_rows, with_day);
            assert(kept =~= with_day.filter(has_an_item(item_rows))) by {
                assert forall|row: Row| kept.count(row) == with_day.filter(
                    has_an_item(item_rows),
                ).count(row) by {
                    let is_left_out = has_key_of_no_row(
                        key_rows,
                        seq![0usize, 0usize],
                        seq![0usize, 1usize],
                    );
                    if !is_equal_to_a_key(row[0], item_rows, 0) {
                        assert(!is_equal_to_a_key(row[0], key_rows[0], 0));
                        assert(is_left_out(row));
                    }
                    if !is_equal_to_a_key(row[1], day_rows, 0) {
                        assert(!is_equal_to_a_key(row[1], key_rows[1], 0));
                        assert(is_left_out(row));
                    }
                }
            }
        }
    }
    sales
}

/// The sums of the plan. The sales are added up by the key of the item first, so that only one
/// row for each item is joined and grouped by its texts.
fn find_sums(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    (item_keys, items): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    days: RecordBatchOperatorSpec,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(day_rows): Ghost<Rows>,
) -> (sums: RecordBatchOperatorSpec)
    requires
        is_table_of_sales(&**table),
        item_keys.worker_count() == worker_count(*dispatcher),
        items.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(item_keys, item_rows, types_of_items()),
        sends_exactly(items, item_rows, types_of_items()),
        sends_exactly(days, day_rows, seq![Type::Int32]),
        are_items(item_rows),
        forall|day: Row| #[trigger] day_rows.count(day) > 0 ==> day.len() == 1,
    ensures
        sums.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sums,
            sums_of_items(sold_of_plan(item_rows, all_sales(&**table), day_rows)),
            types_of_sums(),
        ),
{
    let ghost sale_rows = wanted_sales(item_rows, all_sales(&**table), day_rows);
    let sales = find_wanted_sales(
        dispatcher,
        table,
        item_keys,
        days,
        Ghost(item_rows),
        Ghost(day_rows),
    );
    let sale_types = vec![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32];
    assert(sale_types@ =~= types_of_priced_sales());
    let keys = vec![0];
    let functions = vec![GroupFunction::Sum(1)];
    let total_types = vec![Type::Int32, Type::Decimal { precision: 38, scale: 2 }];
    proof {
        assert(read_columns(keys@) =~= first_column());
        assert(group_functions(functions@, sale_types@) =~= sum_of(read(1)));
        assert(group_types(sale_types@, keys@, functions@) =~= total_types@);
    }
    let totals = group_rows(sales, keys, functions, &sale_types);
    assert(sends_exactly(totals, totals_by_key(sale_rows), total_types@));

    let item_types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    assert(item_types@ =~= types_of_items());
    let (keys, keys_of_totals) = (vec![0], vec![0]);
    let (kept, kept_of_totals) = (vec![1, 2, 3, 4, 5], vec![1]);
    let sold_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    proof {
        assert(equal_columns(keys@, 6, keys_of_totals@) =~= is_key_after(0, 6));
        assert(joined_columns(kept@, 6, kept_of_totals@) =~= item_and_total());
        assert(pick_columns(total_types@, kept_of_totals@) =~= seq![
            Type::Decimal { precision: 38, scale: 2 },
        ]);
        assert(pick_columns(item_types@, kept@) + pick_columns(total_types@, kept_of_totals@)
            =~= sold_types@);
        assert(sold_types@ =~= types_of_sums());
    }
    let sold = join_on_equal_columns(
        items,
        totals,
        (&item_types, &total_types),
        (keys, keys_of_totals),
        (kept, kept_of_totals),
    );
    let keys = vec![1, 2, 0, 3, 4];
    let functions = vec![GroupFunction::Sum(5)];
    proof {
        assert(read_columns(keys@) =~= groups_of_plan());
        assert(group_functions(functions@, sold_types@) =~= sum_of(read(5)));
        assert(group_types(sold_types@, keys@, functions@) =~= sold_types@);
        sums_need_the_totals_of_wanted_sales(item_rows, all_sales(&**table), day_rows);
    }
    group_rows(sold, keys, functions, &sold_types)
}

/// The answer: each sum as a share of the sum of its class, in the order of the query.
fn find_shares(
    sums: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(rows): Ghost<Rows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        sends_exactly(sums, rows, types_of_sums()),
    ensures
        result matches Ok(shares) ==> {
            &&& shares.worker_count() == sums.worker_count()
            &&& sends_in_order(
                shares,
                answers_from_sums(rows, constants.rows()[0]),
                types_of_answer(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let sum_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    assert(sum_types@ =~= types_of_sums());
    let with_sums = add_class_sums(sums, &sum_types, Ghost(rows));
    let both_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    assert(both_types@ =~= types_of_sums().push(Type::Decimal { precision: 38, scale: 2 }));
    let double = ExecNumberType::Double;
    let multiplied = arithmetic(
        column(5),
        ArithmeticOperator::Multiply,
        read_constant(constants, 5, &Type::Decimal { precision: 38, scale: 4 })?,
        ExecNumberType::Decimal { precision: 38, scale: 6 },
    );
    let share = arithmetic(
        cast(multiplied, double),
        ArithmeticOperator::Divide,
        cast(column(6), double),
        double,
    );
    let outputs = vec![column(0), column(1), column(2), column(3), column(4), column(5), share];
    assert(expression_views(outputs@) =~= with_share(given[5]));
    let answer_types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Float64,
    ];
    assert(answer_types@ =~= types_of_answer());
    let shares = compute_rows(with_sums, outputs, &both_types, &answer_types);
    let order = vec![
        OrderBy::new(2, false, true),
        OrderBy::new(3, false, true),
        OrderBy::new(0, false, true),
        OrderBy::new(1, false, true),
        OrderBy::new(6, false, true),
    ];
    assert(sort_keys(order@) =~= order_of_answer());
    let sorted = sort_sent_rows(shares, order, Ghost(answer_types@));
    proof {
        let answers = answers_from_sums(rows, given);
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sorted.can_send(sent, true) implies is_an_answer(sent, answers) by {
            let taken = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
                shares.can_send(taken, true) && is_an_answer(
                    sent,
                    sort(rows_of_workers(taken), order_of_answer()),
                );
            let source = choose|source: Seq<Seq<RecordBatch>>| #[trigger]
                with_sums.can_send(source, true) && rows_of_workers(taken) == project(
                    rows_of_workers(source),
                    with_share(given[5]),
                );
            let found = rows_of_workers(source);
            assert(with_class_sums(rows)(found));
            let output = choose|output: Seq<Row>| #[trigger]
                arrive_in_order(sent, output) && sort(rows_of_workers(taken), order_of_answer())(
                    output,
                );
            let is_answer = |sums: Rows| sorted_shares(sums, given)(output);
            assert(is_answer(found));
            assert(holds_for_one_of(with_class_sums(rows), is_answer));
            assert(answers(output));
        }
    }
    Ok(sorted)
}

/// The whole plan.
fn find_answer(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == table_count(),
        accepts_table_types(0, tables[0].column_types()),
        accepts_table_types(1, tables[1].column_types()),
        accepts_table_types(2, tables[2].column_types()),
    ensures
        result matches Ok(answer) ==> sends_in_order(
            answer,
            answers_from_sums(
                sums_of_plan(rows_of_tables(tables@), constants.rows()[0]),
                constants.rows()[0],
            ),
            types_of_answer(),
        ),
{
    let ghost given = constants.rows()[0];
    let ghost all_tables = rows_of_tables(tables@);
    let ghost item_rows = listed_items(all_tables[0], given);
    let ghost day_rows = days_between(all_tables[2], given);
    assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
    // The items have two readers: the scan of the sales, and the join with their totals.
    let all_items = find_listed_items(dispatcher, constants, tables)?;
    let (mut readers, shared_items) = share_rows(all_items, 2);
    let ghost both_readers = readers@;
    let item_keys = readers.pop().unwrap();
    let items = readers.pop().unwrap();
    assert(item_keys == both_readers[1] && items == both_readers[0]);
    assert(sends_exactly(items, item_rows, types_of_items()));
    assert(sends_exactly(item_keys, item_rows, types_of_items()));
    let days = find_days(dispatcher, constants, tables)?;
    proof {
        assert forall|day: Row| #[trigger] day_rows.count(day) > 0 implies day.len() == 1 by {
            projected_row_has_all_columns(
                filter(project(all_tables[2], key_and_date()), is_between(given)),
                first_column(),
                day,
            );
        }
    }
    let sums = find_sums(
        dispatcher,
        &tables[1],
        (item_keys, items),
        days,
        Ghost(item_rows),
        Ghost(day_rows),
    );
    let shares = find_shares(sums, constants, Ghost(sums_of_plan(all_tables, given)))?;
    Ok(run_with_source(shared_items, shares))
}

/// Creates the chain that runs when the function is called.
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
    let ghost sums = sums_of_plan(all_tables, given);
    let ghost answers = answers_from_sums(sums, given);
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
    }
    match find_answer(dispatcher, constants, tables) {
        Ok(found) => {
            let answer = return_in_order(found, Ghost(answers), Ghost(types_of_answer()));
            proof {
                assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                    answer.can_send(sent, true) implies is_an_answer(
                    sent,
                    plan_answers(all_tables, given, functions@),
                ) by {
                    assert(is_an_answer(sent, answers));
                    let output = choose|output: Seq<Row>| #[trigger]
                        arrive_in_order(sent, output) && answers(output);
                    let found_sums = choose|found_sums: Rows| #[trigger]
                        with_class_sums(sums)(found_sums) && sorted_shares(found_sums, given)(
                            output,
                        );
                    plan_is_its_parts(all_tables, given, functions@, found_sums, output);
                }
            }
            answer
        },
        Err(_) => fail_plan(dispatcher, "a constant of the query cannot be read"),
    }
}

} // verus!
