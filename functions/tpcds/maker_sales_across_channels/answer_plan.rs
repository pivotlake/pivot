//! The chain that runs in place of the plan. The makers of the items of the category, the days
//! of the month and the addresses of the time zone are found once for the three tables of sales.
//! The scan of a table of sales only sends the sales that have the key of a day and of an
//! address, and it sees each of these keys once, so the plan's joins with the days and the
//! addresses are done with it: `two_keys` says why. What is left is the join with the items and
//! the sums.

mod kit_bound;
mod kit_compute;
mod kit_conditions;
mod kit_distinct_keys;
mod kit_dropped_joins;
mod kit_expression;
mod kit_fail;
mod kit_filter;
mod kit_group;
mod kit_group_keys;
mod kit_join;
mod kit_join_kinds;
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
mod two_keys;

use self::kit_distinct_keys::{has_each_key_once, scanned_numbers_are_numbers};
use self::kit_expression::{
    cast, column, compare, constant, expression_views, read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_kinds::keep_rows_with_match;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::{ExecNumberType, cast_value};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::{read_count_constant, read_int32_constant};
use self::page_select_for_plan::{rows_with_keys, select_rows_with_distinct_keys};
use self::plan_parts::*;
use self::two_keys::sales_with_keys_are_in_zone;
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, sends_types, worker_count};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::pipeline::shared_batches::SharedBatches;
use sql_semantics::query::{is_an_answer, rows_of_tables, rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::number::{NumberType, cast as cast_number};
use sql_semantics::sql::operator::{filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is the smallest totals of the makers.
proof fn plan_is_smallest_totals(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == limit(
            sort(totals_of_plan(tables, constants), by_total()),
            constants[4],
            constants[5],
        ),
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

/// The types of an item: its maker and its key.
spec fn item_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32]
}

/// The type of a key.
spec fn key_types() -> Seq<Type> {
    seq![Type::Int32]
}

/// The types of a sale: its item, its day, its address and its price.
spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

/// The types of a sum: its maker and the sum.
spec fn total_types() -> Seq<Type> {
    seq![Type::Int32, Type::Decimal { precision: 38, scale: 2 }]
}

/// The items whose maker has an item of the category: the maker and the key of each.
fn find_listed_items(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok(listed) ==> {
            &&& listed.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                listed,
                listed_items(
                    rows_of_tables(tables@)[3],
                    rows_of_tables(tables@)[4],
                    constants.rows()[0],
                ),
                item_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[3] == table_rows(tables[3].rows_by_row_group()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![13, 0];
    let types = vec![Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= maker_and_key());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
        assert(types@ =~= item_types());
    }
    let all_items = scan_rows(dispatcher, &tables[3], columns);
    let columns = vec![12, 13];
    let listing_types = vec![Type::Utf8, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= category_and_maker());
        assert(pick_columns(tables[4].column_types(), columns@) =~= listing_types@);
    }
    let listing = scan_rows(dispatcher, &tables[4], columns);
    let category = read_constant(constants, 0, &Type::Utf8)?;
    let conditions = vec![compare(column(0), CompareType::Equal, category)];
    assert(expression_views(conditions@) =~= is_of_category(given));
    let of_category = keep_rows(listing, conditions, &listing_types);
    let maker_type = vec![Type::Int32];
    let columns = vec![1];
    proof {
        assert(read_columns(columns@) =~= only_second());
        assert(pick_columns(listing_types@, columns@) =~= maker_type@);
    }
    let makers = pick_columns_of(of_category, columns, Ghost(listing_types@));
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(maker_type@, columns@) =~= maker_type@);
    }
    let listed_makers = pick_columns_of(makers, columns, Ghost(maker_type@));
    assert(sends_exactly(
        listed_makers,
        makers_of_category(rows_of_tables(tables@)[4], given),
        maker_type@,
    ));
    let (keys, keys_of_makers) = (vec![0], vec![0]);
    let kept = vec![0, 1];
    proof {
        assert(equal_columns(keys@, 2, keys_of_makers@) =~= has_listed_maker());
        assert(read_columns(kept@) =~= first_two());
        assert(pick_columns(types@, kept@) =~= item_types());
        assert(sends_exactly(
            all_items,
            project(rows_of_tables(tables@)[3], maker_and_key()),
            types@,
        ));
    }
    Ok(keep_rows_with_match(all_items, listed_makers, (&types, &maker_type), (keys, keys_of_makers), kept))
}

/// The keys of the days of the month.
fn find_days(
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
            days_of_month(rows_of_tables(tables@)[1], constants.rows()[0]),
            key_types(),
        ),
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(rows_of_tables(tables@)[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![0, 6, 8];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= day_columns());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[1], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 1))),
        compare(column(2), CompareType::Equal, constant(read_int32_constant(constants, 2))),
    ];
    assert(expression_views(conditions@) =~= is_in_month(given));
    let of_month = keep_rows(all_days, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(types@, columns@) =~= key_types());
    }
    pick_columns_of(of_month, columns, Ghost(types@))
}

/// Whether the offset of an address is `offset`.
spec fn has_offset(offset: Value) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(as_offset(c(1))),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Constant(offset)),
        },
    ]
}

/// The addresses of the zone are those whose offset is the constant, cast as the plan does it.
proof fn zone_is_compared_with_its_offset(addresses: Rows, constants: Row, offset: Value)
    requires
        offset == cast_number(constants[3], NumberType::Decimal { precision: 12, scale: 2 }),
    ensures
        filter(addresses, has_offset(offset)) == filter(addresses, is_in_zone(constants)),
{
    reveal_with_fuel(evaluate, 3);
    let (first, second) = (has_offset(offset), is_in_zone(constants));
    assert forall|row: Row| #[trigger] passes_all(first, row) == passes_all(second, row) by {
        assert(evaluate(first[0], row) == evaluate(second[0], row));
        assert(first.len() == 1 && second.len() == 1);
    }
    assert(filter(addresses, first) =~= filter(addresses, second));
}

/// The keys of the addresses in the time zone.
fn find_addresses(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
    ensures
        result matches Ok(addresses) ==> {
            &&& addresses.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                addresses,
                addresses_of_zone(rows_of_tables(tables@)[2], constants.rows()[0]),
                key_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(rows_of_tables(tables@)[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let columns = vec![0, 11];
    let types = vec![Type::Int32, Type::Decimal { precision: 5, scale: 2 }];
    proof {
        assert(read_columns(columns@) =~= address_columns());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
    }
    let all_addresses = scan_rows(dispatcher, &tables[2], columns);
    // The constant is cast once, and not for each address.
    let offset = cast_value(
        read_int32_constant(constants, 3),
        ExecNumberType::Decimal { precision: 12, scale: 2 },
    )?;
    let ghost offset_value = offset@;
    let conditions = vec![
        compare(
            cast(column(1), ExecNumberType::Decimal { precision: 12, scale: 2 }),
            CompareType::Equal,
            constant(offset),
        ),
    ];
    proof {
        assert(expression_views(conditions@) =~= has_offset(offset_value));
        zone_is_compared_with_its_offset(
            project(rows_of_tables(tables@)[2], address_columns()),
            given,
            offset_value,
        );
    }
    let in_zone = keep_rows(all_addresses, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= only_first());
        assert(pick_columns(types@, columns@) =~= key_types());
    }
    Ok(pick_columns_of(in_zone, columns, Ghost(types@)))
}

/// Three readers of a chain, which all send its rows.
fn share_with_three(
    dispatcher: &DataFlowDispatcher,
    chain: RecordBatchOperatorSpec,
    Ghost(rows): Ghost<Rows>,
    Ghost(types): Ghost<Seq<Type>>,
) -> (readers: (
    RecordBatchOperatorSpec,
    RecordBatchOperatorSpec,
    RecordBatchOperatorSpec,
    SharedBatches,
))
    requires
        chain.worker_count() == worker_count(*dispatcher),
        sends_exactly(chain, rows, types),
    ensures
        readers.0.worker_count() == worker_count(*dispatcher),
        readers.1.worker_count() == worker_count(*dispatcher),
        readers.2.worker_count() == worker_count(*dispatcher),
        readers.3.source().worker_count() == worker_count(*dispatcher),
        sends_exactly(readers.0, rows, types),
        sends_exactly(readers.1, rows, types),
        sends_exactly(readers.2, rows, types),
{
    let (mut readers, shared) = share_rows(chain, 3);
    let ghost all = readers@;
    let third = readers.pop().unwrap();
    let second = readers.pop().unwrap();
    let first = readers.pop().unwrap();
    assert(first == all[0] && second == all[1] && third == all[2]);
    (first, second, third, shared)
}

/// The item, the price and the address of the sales in the month and the time zone.
fn find_sales_in_zone(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    (days, addresses): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    Ghost(day_rows): Ghost<Rows>,
    Ghost(address_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        columns.len() == 4,
        has_readable_columns(table.column_types(), columns@),
        pick_columns(table.column_types(), columns@) == sale_types(),
        days.worker_count() == worker_count(*dispatcher),
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, day_rows, key_types()),
        sends_exactly(addresses, address_rows, key_types()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sales,
            sales_in_zone(
                project(table_rows(table.rows_by_row_group()), read_columns(columns@)),
                day_rows,
                address_rows,
            ),
            seq![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32],
        ),
{
    let ghost read = columns@;
    let ghost all_sales = project(table_rows(table.rows_by_row_group()), read_columns(read));
    let types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }];
    assert(types@ =~= sale_types());
    let ghost key_rows = seq![day_rows, address_rows];
    let ghost types_of_keys = seq![key_types(), key_types()];
    let ghost key_chains = seq![days, addresses];
    let chains_with_keys = vec![days, addresses];
    let (key_columns, filter_columns) = (vec![0, 0], vec![1, 2]);
    let distinct_keys = vec![true, true];
    proof {
        assert(chains_with_keys@ =~= key_chains);
        assert(key_columns@ =~= seq![0usize, 0usize]);
        assert(filter_columns@ =~= seq![1usize, 2usize]);
    }
    let selected = select_rows_with_distinct_keys(
        dispatcher,
        table,
        columns,
        &types,
        chains_with_keys,
        key_columns,
        filter_columns,
        distinct_keys,
        Ghost(key_rows),
        Ghost(types_of_keys),
    );
    let ghost selected_rows = rows_with_keys(
        all_sales,
        key_rows,
        seq![0usize, 0usize],
        seq![1usize, 2usize],
    );
    assert(sends_exactly(selected, selected_rows, types@));
    let columns = vec![0, 3, 2];
    let ghost picked = seq![0usize, 3usize, 2usize];
    proof {
        assert(columns@ =~= picked);
        assert(pick_columns(types@, columns@) =~= seq![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32]);
    }
    let sales = pick_columns_of(selected, columns, Ghost(types@));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            sales.can_send(sent, true) implies rows_of_workers(sent) == sales_in_zone(
            all_sales,
            day_rows,
            address_rows,
        ) by {
            let taken = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
                selected.can_send(taken, true) && rows_of_workers(sent) == project(
                    rows_of_workers(taken),
                    read_columns(picked),
                );
            assert(rows_of_workers(taken) == selected_rows);
            assert(has_each_key_once(key_rows[0], 0));
            assert(has_each_key_once(key_rows[1], 0));
            assert forall|sale: Row| #[trigger] all_sales.count(sale) > 0 implies sale.len() == 4
                && is_null_or::<i32>(sale, 1) && is_null_or::<i32>(sale, 2) by {
                scanned_numbers_are_numbers(&**table, read, sale);
                assert(pick_columns(table.column_types(), read)[1] == Type::Int32);
                assert(pick_columns(table.column_types(), read)[2] == Type::Int32);
                assert(table.column_types()[read[1] as int] == Type::Int32);
                assert(table.column_types()[read[2] as int] == Type::Int32);
            }
            sales_with_keys_are_in_zone(all_sales, day_rows, address_rows);
        }
    }
    sales
}

/// The sum of the sales of each maker in one table of sales.
fn find_sums_of_channel(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    (days, addresses, items): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    Ghost(day_rows): Ghost<Rows>,
    Ghost(address_rows): Ghost<Rows>,
    Ghost(item_rows): Ghost<Rows>,
) -> (sums: RecordBatchOperatorSpec)
    requires
        columns.len() == 4,
        has_readable_columns(table.column_types(), columns@),
        pick_columns(table.column_types(), columns@) == sale_types(),
        days.worker_count() == worker_count(*dispatcher),
        addresses.worker_count() == worker_count(*dispatcher),
        items.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, day_rows, key_types()),
        sends_exactly(addresses, address_rows, key_types()),
        sends_exactly(items, item_rows, item_types()),
    ensures
        sums.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sums,
            sums_of_channel(
                sales_in_zone(
                    project(table_rows(table.rows_by_row_group()), read_columns(columns@)),
                    day_rows,
                    address_rows,
                ),
                item_rows,
            ),
            total_types(),
        ),
{
    let ghost sale_rows = sales_in_zone(
        project(table_rows(table.rows_by_row_group()), read_columns(columns@)),
        day_rows,
        address_rows,
    );
    let sales = find_sales_in_zone(
        dispatcher,
        table,
        columns,
        (days, addresses),
        Ghost(day_rows),
        Ghost(address_rows),
    );
    let zone_types = vec![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32];
    let types_of_items = vec![Type::Int32, Type::Int32];
    assert(zone_types@ =~= seq![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32]);
    assert(types_of_items@ =~= item_types());
    let (keys, keys_of_items) = (vec![0], vec![1]);
    let (kept, kept_of_items) = (vec![1], vec![0]);
    let maker_types = vec![Type::Decimal { precision: 7, scale: 2 }, Type::Int32];
    proof {
        assert(equal_columns(keys@, 3, keys_of_items@) =~= is_item_of_sale());
        assert(joined_columns(kept@, 3, kept_of_items@) =~= price_and_maker());
        assert(pick_columns(zone_types@, kept@) + pick_columns(types_of_items@, kept_of_items@)
            =~= maker_types@);
    }
    let with_makers = join_on_equal_columns(
        sales,
        items,
        (&zone_types, &types_of_items),
        (keys, keys_of_items),
        (kept, kept_of_items),
    );
    assert(sends_exactly(with_makers, sales_with_makers(sale_rows, item_rows), maker_types@));

    // The sum of each maker, through the three projections of the plan.
    let keys = vec![1];
    let functions = vec![GroupFunction::Sum(0)];
    proof {
        assert(read_columns(keys@) =~= only_second());
        assert(group_functions(functions@, maker_types@) =~= sum_of_column(0));
        assert(group_types(maker_types@, keys@, functions@) =~= total_types());
    }
    let sums = group_rows(with_makers, keys, functions, &maker_types);
    pick_both(pick_both(pick_both(sums)))
}

/// Both columns of a sum.
fn pick_both(sums: RecordBatchOperatorSpec) -> (picked: RecordBatchOperatorSpec)
    requires
        sends_types(sums, total_types()),
    ensures
        picked.worker_count() == sums.worker_count(),
        sends_types(picked, total_types()),
        forall|rows: Rows| #[trigger]
            sends_exactly(sums, rows, total_types()) ==> sends_exactly(
                picked,
                project(rows, first_two()),
                total_types(),
            ),
{
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= first_two());
        assert(pick_columns(total_types(), columns@) =~= total_types());
    }
    pick_columns_of(sums, columns, Ghost(total_types()))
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
        tables[6] == tables[1],
        tables[7] == tables[2],
        tables[8] == tables[3],
        tables[9] == tables[4],
        tables[11] == tables[1],
        tables[12] == tables[2],
        tables[13] == tables[3],
        tables[14] == tables[4],
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost item_rows = listed_items(all_tables[3], all_tables[4], given);
    let ghost day_rows = days_of_month(all_tables[1], given);
    let ghost address_rows = addresses_of_zone(all_tables[2], given);
    proof {
        plan_is_smallest_totals(all_tables, given, functions@);
        assert forall|table: int| 0 <= table < 15 implies #[trigger] all_tables[table] == table_rows(
            tables[table].rows_by_row_group(),
        ) by {}
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(5, tables[5].column_types()));
        assert(accepts_table_types(10, tables[10].column_types()));
        assert(all_tables[6] == all_tables[1] && all_tables[11] == all_tables[1]);
        assert(all_tables[7] == all_tables[2] && all_tables[12] == all_tables[2]);
        assert(all_tables[8] == all_tables[3] && all_tables[13] == all_tables[3]);
        assert(all_tables[9] == all_tables[4] && all_tables[14] == all_tables[4]);
    }
    let row_count = read_count_constant(constants, 4);
    let offset = read_count_constant(constants, 5);
    let listed = match find_listed_items(dispatcher, constants, tables) {
        Ok(listed) => listed,
        Err(_) => {
            return fail_plan(dispatcher, "the category cannot be read");
        },
    };
    let (items, more_items, last_items, shared_items) = share_with_three(
        dispatcher,
        listed,
        Ghost(item_rows),
        Ghost(item_types()),
    );
    let (days, more_days, last_days, shared_days) = share_with_three(
        dispatcher,
        find_days(dispatcher, constants, tables),
        Ghost(day_rows),
        Ghost(key_types()),
    );
    let zone = match find_addresses(dispatcher, constants, tables) {
        Ok(zone) => zone,
        Err(_) => {
            return fail_plan(dispatcher, "the offset of the time zone cannot be read");
        },
    };
    let (addresses, more_addresses, last_addresses, shared_addresses) = share_with_three(
        dispatcher,
        zone,
        Ghost(address_rows),
        Ghost(key_types()),
    );

    let (columns, more_columns, last_columns) = (
        vec![2, 0, 6, 15],
        vec![15, 0, 6, 23],
        vec![3, 0, 7, 23],
    );
    proof {
        assert(read_columns(columns@) =~= store_columns());
        assert(read_columns(more_columns@) =~= catalog_columns());
        assert(read_columns(last_columns@) =~= web_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= sale_types());
        assert(pick_columns(tables[5].column_types(), more_columns@) =~= sale_types());
        assert(pick_columns(tables[10].column_types(), last_columns@) =~= sale_types());
    }
    let in_stores = find_sums_of_channel(
        dispatcher,
        &tables[0],
        columns,
        (days, addresses, items),
        Ghost(day_rows),
        Ghost(address_rows),
        Ghost(item_rows),
    );
    let by_catalog = find_sums_of_channel(
        dispatcher,
        &tables[5],
        more_columns,
        (more_days, more_addresses, more_items),
        Ghost(day_rows),
        Ghost(address_rows),
        Ghost(item_rows),
    );
    let on_web = find_sums_of_channel(
        dispatcher,
        &tables[10],
        last_columns,
        (last_days, last_addresses, last_items),
        Ghost(day_rows),
        Ghost(address_rows),
        Ghost(item_rows),
    );
    let ghost store_sums = sums_of_tables(all_tables, 0, store_columns(), given);
    let ghost catalog_sums = sums_of_tables(all_tables, 5, catalog_columns(), given);
    let ghost web_sums = sums_of_tables(all_tables, 10, web_columns(), given);
    assert(sends_exactly(in_stores, store_sums, total_types()));
    assert(sends_exactly(by_catalog, catalog_sums, total_types()));
    assert(sends_exactly(on_web, web_sums, total_types()));

    // The total of each maker, and the smallest of them.
    let types_of_sums = vec![Type::Int32, Type::Decimal { precision: 38, scale: 2 }];
    assert(types_of_sums@ =~= total_types());
    let two = unite_rows(in_stores, by_catalog, &types_of_sums);
    let three = unite_rows(two, on_web, &types_of_sums);
    let keys = vec![0];
    let functions = vec![GroupFunction::Sum(1)];
    proof {
        assert(read_columns(keys@) =~= only_first());
        assert(group_functions(functions@, types_of_sums@) =~= sum_of_column(1));
        assert(group_types(types_of_sums@, keys@, functions@) =~= total_types());
    }
    let totals = pick_both(group_rows(three, keys, functions, &types_of_sums));
    let ghost total_rows = totals_of_plan(all_tables, given);
    assert(sends_exactly(totals, total_rows, total_types()));
    let order = vec![OrderBy::new(1, false, false)];
    assert(sort_keys(order@) =~= by_total());
    let sorted = sort_and_limit_rows(totals, order, row_count, offset, Ghost(total_types()));
    let ghost answers = limit(sort(total_rows, by_total()), given[4], given[5]);
    assert(sends_in_order(sorted, answers, total_types()));
    // The whole plan runs with the chains that its readers take their rows from.
    let whole = run_with_source(
        shared_items,
        run_with_source(shared_addresses, run_with_source(shared_days, sorted)),
    );
    return_in_order(whole, Ghost(answers), Ghost(total_types()))
}

} // verus!
