//! The chain that runs in place of the plan. The plan joins every sale of the quarter with its
//! customer, the address of the customer and its item, and then keeps the sales that count:
//! those to a listed zip, and those of an item with a listed id. Here the counted sales are
//! found in two parts that have no sale in common, each with the joins of the plan on fewer
//! rows:
//!
//! - the sales to listed zips, starting from the addresses: the addresses with a listed zip,
//!   the customers at one of them, and the sales of the quarter to one of those customers,
//! - the other sales, starting from the items: the items with a listed id, the sales of the
//!   quarter of one of them, their customers, and the addresses of those.
//!
//! The scans of the customers, the sales and the addresses only send the rows with a key of the
//! rows before them.

mod column_types;
mod joined_pairs;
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
mod lost_rows_of_both;
mod lost_rows_of_filters;
mod mark_with_listed;
mod match_with_listed;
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
mod row_values;
mod sales_of_listed_items;
mod sales_to_listed_zips;
mod unread_columns;

use self::column_types::{
    address_types, address_with_start_types, answer_types, create_address_types,
    create_address_with_start_types, create_customer_types, create_day_key_types, create_id_types,
    create_item_key_types, create_item_types, create_marked_address_types,
    create_marked_item_types, create_price_types, create_sale_on_day_types,
    create_sale_to_address_types, create_sale_types, create_sale_with_customer_types,
    create_sale_with_item_types, customer_types, day_key_types, id_types, item_key_types,
    item_types, marked_address_types, marked_item_types, price_types, sale_on_day_types,
    sale_to_address_types, sale_types, sale_with_customer_types, sale_with_item_types,
};
use self::kit_call::{call_function, columns_and_call};
use self::kit_compute::compute_rows;
use self::kit_expression::{
    ExecExpression, case, column, compare, constant, expression_views, or, read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_kinds::keep_rows_with_match;
use self::kit_join_order::{project_both, projected_rows_have_all_columns};
use self::kit_join_sides::{have_width, join_keeping_first};
use self::kit_lost_rows::find_source_of_projected;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::{ExecValue, read_count_constant, read_int32_constant};
use self::lost_rows_of_filters::filter_is_in_two_parts;
use self::mark_with_listed::{
    compare_with_listed_texts, in_reverse, is_listed_value, is_one_of, mark_rows_with_listed_texts,
    reversed_values_are_the_same, rows_of_values, rows_with_marks,
};
use self::match_with_listed::{is_value_of_row, only_column, rows_with_listed_numbers_are_kept};
use self::page_select_for_plan::{rows_with_keys, select_rows_with_keys};
use self::plan_parts::{
    JoinedRows, address_and_mark, address_and_sale, address_and_start_of_zip, address_columns,
    addresses_with_marks, all_three_columns, by_zip_and_city, customer_columns, day_columns,
    days_of_quarter, first_column, first_sums, first_sums_of_plan, ids_of_plan, is_counted,
    is_customer_of_sale, is_day_of_sale, is_in_quarter, is_item_of_sale, is_key_of_item,
    is_listed_start, is_sale_to_address, item_columns, items_with_listed_keys, keys_of_query,
    listed_keys, listed_starts, prices_of_plan, rows_of_plan, sale_and_address, sale_and_day,
    sale_and_item_mark, sale_columns, sales_on_days, sales_to_addresses, sales_with_customers,
    sales_with_item_keys, sales_with_items, second_column, starts_of_query, sum_of_prices,
    sums_by_zip_and_city, zip_and_city, zip_city_and_price, zip_city_and_price_of_sale,
};
use self::row_values::{
    can_be_listed, have_values, is_counted_elsewhere, is_listed_address, is_not_to_listed_zip,
    is_text_or_null, is_to_listed_zip, marked_addresses_have_values, marked_items_have_values,
    sale_is_to_listed_zip_or_not,
};
use self::sales_of_listed_items::{
    addresses_of_listed_items, has_listed_id, items_with_listed_ids,
    items_with_listed_ids_are_kept, key_and_true, listed_on_days, listed_with_customers,
    rows_of_listed_items, rows_of_listed_items_make_the_counted_elsewhere,
};
use self::sales_to_listed_zips::{
    listed_are_among_those_that_can_be, rows_of_listed_zips, rows_of_listed_zips_make_their_prices,
};
use crate::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, RecordBatchOperatorSpec, UnaryError};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::facts::table_rows::each_row_is_in_a_row_group;
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, worker_count};
use sql_semantics::pipeline::column_value::{is_null_or, only_returns};
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate, evaluate_operands};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{mark_join, product, semi_join};
use sql_semantics::sql::operator::{
    filter, list_rows, passes_all, project, read_columns, union_all,
};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is the first sums by zip and city of the counted sales.
proof fn plan_is_first_sums(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == first_sums_of_plan(
            tables,
            constants,
            functions,
        ),
{
    // The steps of the plan are compared as they are written, and not by what they return.
    hide(project);
    hide(filter);
    hide(product);
    hide(mark_join);
    hide(semi_join);
    hide(list_rows);
    hide(aggregate);
    hide(sort);
    hide(limit);
}

/// Whether these are the six tables of the plan, with the types that pivot says they have.
pub open spec fn are_tables_of_plan(tables: Seq<Arc<ParquetTable>>) -> bool {
    &&& tables.len() == table_count()
    &&& forall|table: int|
        0 <= table < tables.len() ==> accepts_table_types(
            table,
            (#[trigger] tables[table]).column_types(),
        )
}

/// The addresses of the plan before they have their marks.
pub open spec fn addresses_of_plan(tables: Seq<Rows>) -> Rows {
    project(tables[0], address_columns())
}

/// The items of the plan before they have their marks.
pub open spec fn items_of_plan(tables: Seq<Rows>) -> Rows {
    project(tables[4], item_columns())
}

/// The items with a true mark: those whose id is one of the ids of the plan.
pub open spec fn listed_items_of_plan(tables: Seq<Rows>, constants: Row) -> Rows {
    items_with_listed_ids(items_of_plan(tables), ids_of_plan(tables, constants))
}

/// The rows that the joins read have the values that the conditions of the two parts read.
proof fn rows_of_plan_have_values(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        have_values(rows_of_plan(tables, constants, functions)),
        have_width(items_of_plan(tables), 2),
{
    let all = rows_of_plan(tables, constants, functions);
    marked_addresses_have_values(addresses_of_plan(tables), constants, functions[0]);
    projected_rows_have_all_columns(tables[1], sale_columns());
    projected_rows_have_all_columns(
        filter(project(tables[2], day_columns()), is_in_quarter(constants)),
        first_column(),
    );
    projected_rows_have_all_columns(tables[3], customer_columns());
    projected_rows_have_all_columns(tables[4], item_columns());
    marked_items_have_values(items_of_plan(tables), ids_of_plan(tables, constants));
}

/// The starts of zips that the query lists are texts.
proof fn starts_of_query_are_texts(constants: Row)
    requires
        accepts_constants(constants),
    ensures
        forall|i: int|
            0 <= i < starts_of_query(constants).len() ==> #[trigger] starts_of_query(
                constants,
            )[i] is Text,
{
    assert forall|i: int| 0 <= i < starts_of_query(constants).len() implies #[trigger] starts_of_query(
        constants,
    )[i] is Text by {
        assert(is_null_or::<&[u8]>(constants, i + 2));
        assert(starts_of_query(constants)[i] == constants[i + 2]);
    }
}

/// The keys of items that the query lists are whole numbers, also from the last to the first.
proof fn keys_of_query_are_numbers(constants: Row)
    requires
        accepts_constants(constants),
    ensures
        forall|i: int|
            0 <= i < keys_of_query(constants).len() ==> #[trigger] in_reverse(
                keys_of_query(constants),
            )[i] is Integer,
{
    let keys = keys_of_query(constants);
    assert forall|i: int| 0 <= i < keys.len() implies #[trigger] in_reverse(keys)[i] is Integer by {
        let j = keys.len() - 1 - i;
        assert(is_null_or::<i32>(constants, j + 11));
        assert(keys[j] == constants[j + 11]);
        assert(in_reverse(keys)[i] == keys[j]);
    }
}

/// The addresses with the starts of their zips have four columns, and a text or NULL as the
/// start.
proof fn starts_of_zips_are_texts(addresses: Rows, function: PivotFunction)
    requires
        only_returns::<&[u8]>(function),
    ensures
        forall|row: Row| #[trigger]
            project(addresses, address_and_start_of_zip(function)).count(row) > 0 ==> row.len() == 4
                && is_text_or_null(row[3]),
{
    let with_starts = project(addresses, address_and_start_of_zip(function));
    assert forall|row: Row| #[trigger] with_starts.count(row) > 0 implies row.len() == 4
        && is_text_or_null(row[3]) by {
        let source = find_source_of_projected(addresses, address_and_start_of_zip(function), row);
        let arguments = evaluate_operands(seq![Expression::Column(1)], source);
        assert(row[3] == function.call(arguments)) by {
            reveal_with_fuel(evaluate, 2);
        }
        assert(is_null_or::<&[u8]>(seq![function.call(arguments)], 0));
    }
}

/// The zips, cities and prices of the counted sales are those of the sales to listed zips that
/// the first part makes, and those of the other counted sales that the second part makes.
proof fn counted_prices_are_in_two_parts(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
)
    ensures
        prices_of_plan(tables, constants, functions) == union_all(
            sales_with_item_keys(
                rows_of_listed_zips(rows_of_plan(tables, constants, functions)).sales_to_addresses(),
                project(items_of_plan(tables), first_column()),
            ),
            project(
                filter(
                    rows_of_listed_items(
                        addresses_of_plan(tables),
                        rows_of_plan(tables, constants, functions),
                        listed_items_of_plan(tables, constants),
                        constants,
                        functions[0],
                    ).sales_with_items(),
                    is_counted_elsewhere(),
                ),
                zip_city_and_price(),
            ),
        ),
{
    let all = rows_of_plan(tables, constants, functions);
    let items = items_of_plan(tables);
    let ids = ids_of_plan(tables, constants);
    let listed = listed_items_of_plan(tables, constants);
    let joined = all.sales_with_items();
    let not_to_listed = seq![is_not_to_listed_zip()];
    rows_of_plan_have_values(tables, constants, functions);
    rows_of_listed_zips_make_their_prices(all, items, ids);
    items_with_listed_ids_are_kept(items, ids);
    rows_of_listed_items_make_the_counted_elsewhere(
        addresses_of_plan(tables),
        all,
        listed,
        constants,
        functions[0],
    );
    assert forall|row: Row|
        #![trigger joined.count(row)]
        joined.count(row) > 0 implies passes_all(is_to_listed_zip(), row) != passes_all(
        not_to_listed,
        row,
    ) by {
        sale_is_to_listed_zip_or_not(row);
    }
    filter_is_in_two_parts(joined, is_to_listed_zip(), not_to_listed, is_counted());
    project_both(
        filter(filter(joined, is_to_listed_zip()), is_counted()),
        filter(joined, is_counted_elsewhere()),
        zip_city_and_price(),
    );
}

/// The keys of the days of the quarter that is asked for.
fn find_days_of_quarter(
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
            days_of_quarter(
                project(rows_of_tables(tables@)[2], day_columns()),
                constants.rows()[0],
            ),
            day_key_types(),
        ),
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(rows_of_tables(tables@)[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let columns = vec![0, 10, 6];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= day_columns());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[2], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 0))),
        compare(column(2), CompareType::Equal, constant(read_int32_constant(constants, 1))),
    ];
    assert(expression_views(conditions@) =~= is_in_quarter(given));
    let in_quarter = keep_rows(all_days, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= first_column());
        assert(pick_columns(types@, columns@) =~= day_key_types());
    }
    pick_columns_of(in_quarter, columns, Ghost(types@))
}

/// Every address, without its mark.
fn scan_addresses(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (addresses:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(addresses, addresses_of_plan(rows_of_tables(tables@)), address_types()),
{
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let columns = vec![0, 9, 6];
    proof {
        assert(read_columns(columns@) =~= address_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= address_types());
    }
    scan_rows(dispatcher, &tables[0], columns)
}

/// Every item, without its mark.
fn scan_items(dispatcher: &DataFlowDispatcher, tables: &[Arc<ParquetTable>]) -> (items:
    RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
    ensures
        items.worker_count() == worker_count(*dispatcher),
        sends_exactly(items, items_of_plan(rows_of_tables(tables@)), item_types()),
{
    proof {
        assert(accepts_table_types(4, tables[4].column_types()));
        assert(rows_of_tables(tables@)[4] == table_rows(tables[4].rows_by_row_group()));
    }
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= item_columns());
        assert(pick_columns(tables[4].column_types(), columns@) =~= item_types());
    }
    scan_rows(dispatcher, &tables[4], columns)
}

/// The constants of the nine starts of zips.
fn read_listed_starts(constants: &RecordBatch) -> (result: Result<Vec<ExecExpression>, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        result matches Ok(texts) ==> {
            &&& texts.len() == 9
            &&& forall|i: int|
                0 <= i < 9 ==> (#[trigger] texts[i])@ == Expression::Constant(
                    starts_of_query(constants.rows()[0])[i],
                )
        },
{
    let first = read_constant(constants, 2, &Type::Utf8)?;
    let second = read_constant(constants, 3, &Type::Utf8)?;
    let third = read_constant(constants, 4, &Type::Utf8)?;
    let fourth = read_constant(constants, 5, &Type::Utf8)?;
    let fifth = read_constant(constants, 6, &Type::Utf8)?;
    let sixth = read_constant(constants, 7, &Type::Utf8)?;
    let seventh = read_constant(constants, 8, &Type::Utf8)?;
    let eighth = read_constant(constants, 9, &Type::Utf8)?;
    let ninth = read_constant(constants, 10, &Type::Utf8)?;
    Ok(vec![first, second, third, fourth, fifth, sixth, seventh, eighth, ninth])
}

/// The constants of the ten keys of items.
fn read_listed_keys(constants: &RecordBatch) -> (result: Result<Vec<ExecExpression>, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        result matches Ok(numbers) ==> {
            &&& numbers.len() == 10
            &&& forall|i: int|
                0 <= i < 10 ==> (#[trigger] numbers[i])@ == Expression::Constant(
                    keys_of_query(constants.rows()[0])[i],
                )
        },
{
    let first = read_constant(constants, 11, &Type::Int32)?;
    let second = read_constant(constants, 12, &Type::Int32)?;
    let third = read_constant(constants, 13, &Type::Int32)?;
    let fourth = read_constant(constants, 14, &Type::Int32)?;
    let fifth = read_constant(constants, 15, &Type::Int32)?;
    let sixth = read_constant(constants, 16, &Type::Int32)?;
    let seventh = read_constant(constants, 17, &Type::Int32)?;
    let eighth = read_constant(constants, 18, &Type::Int32)?;
    let ninth = read_constant(constants, 19, &Type::Int32)?;
    let tenth = read_constant(constants, 20, &Type::Int32)?;
    Ok(vec![first, second, third, fourth, fifth, sixth, seventh, eighth, ninth, tenth])
}

/// The addresses with the start of the zip in one more column, which is what `function`
/// returns for the zip.
fn add_starts_of_zips(
    addresses: RecordBatchOperatorSpec,
    function: &PivotFunction,
    Ghost(rows): Ghost<Rows>,
) -> (with_starts: RecordBatchOperatorSpec)
    requires
        function.argument_types().len() == 1,
        function.argument_types()[0] == Type::Utf8,
        function.result_type() == Type::Utf8,
        sends_exactly(addresses, rows, address_types()),
    ensures
        with_starts.worker_count() == addresses.worker_count(),
        sends_exactly(
            with_starts,
            project(rows, address_and_start_of_zip(*function)),
            address_with_start_types(),
        ),
{
    let arguments = vec![1];
    proof {
        assert(function.argument_types() =~= pick_columns(address_types(), arguments@));
        assert(read_columns(arguments@) =~= seq![Expression::Column(1)]);
        assert(columns_and_call(3, *function, arguments@) =~= address_and_start_of_zip(*function));
        assert(address_with_start_types() =~= address_types().push(function.result_type()));
    }
    call_function(addresses, function, arguments, Ghost(address_types()))
}

/// The addresses with the mark that says whether the start of the zip, which they have in the
/// last column, is listed. `texts` are the listed starts.
fn mark_addresses(
    with_starts: RecordBatchOperatorSpec,
    texts: Vec<ExecExpression>,
    Ghost(rows): Ghost<Rows>,
    Ghost(given): Ghost<Row>,
) -> (marked: RecordBatchOperatorSpec)
    requires
        accepts_constants(given),
        sends_exactly(with_starts, rows, address_with_start_types()),
        texts.len() == 9,
        forall|i: int|
            0 <= i < 9 ==> (#[trigger] texts[i])@ == Expression::Constant(
                starts_of_query(given)[i],
            ),
    ensures
        marked.worker_count() == with_starts.worker_count(),
        sends_exactly(marked, addresses_with_marks(rows, given), marked_address_types()),
{
    let ghost listed = starts_of_query(given);
    let types = create_address_with_start_types();
    proof {
        assert(rows_of_values(listed) =~~= listed_starts(given));
        starts_of_query_are_texts(given);
    }
    let marked = mark_rows_with_listed_texts(with_starts, 3, texts, &types, Ghost(listed));
    let ghost marked_types = types@.push(Type::Boolean);
    let columns = vec![0, 1, 2, 4];
    proof {
        assert(is_listed_value(3, 4) == is_listed_start());
        assert(sends_exactly(marked, rows_with_marks(rows, 3, 4, listed), marked_types));
        assert(read_columns(columns@) =~= address_and_mark());
        assert(pick_columns(marked_types, columns@) =~= marked_address_types());
    }
    pick_columns_of(marked, columns, Ghost(marked_types))
}

/// The ids that the items are marked with: those of the items with one of the ten keys.
fn find_listed_ids(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        are_tables_of_plan(tables@),
        forall|row: Row| #[trigger]
            rows_of_tables(tables@)[5].count(row) > 0 ==> accepts_row(5, row),
    ensures
        result matches Ok(ids) ==> {
            &&& ids.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                ids,
                ids_of_plan(rows_of_tables(tables@), constants.rows()[0]),
                id_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let ghost keys = keys_of_query(given);
    let ghost compared = in_reverse(keys);
    let ghost table = rows_of_tables(tables@)[5];
    let ghost items = project(table, item_columns());
    proof {
        assert(accepts_table_types(5, tables[5].column_types()));
        assert(table == table_rows(tables[5].rows_by_row_group()));
    }
    let columns = vec![0, 1];
    let types = create_item_types();
    proof {
        assert(read_columns(columns@) =~= item_columns());
        assert(pick_columns(tables[5].column_types(), columns@) =~= item_types());
    }
    let all_items = scan_rows(dispatcher, &tables[5], columns);
    let numbers = read_listed_keys(constants)?;
    let is_listed_key = compare_with_listed_texts(0, numbers, Ghost(keys));
    let has_listed_key = vec![is_listed_key];
    assert(expression_views(has_listed_key@) =~= seq![is_one_of(0, compared)]);
    let with_keys = keep_rows(all_items, has_listed_key, &types);
    proof {
        assert forall|row: Row| #[trigger] items.count(row) > 0 implies row.len() == 2 && (
        row[0] is Null || row[0] is Integer) by {
            let source = find_source_of_projected(table, item_columns(), row);
            assert(accepts_row(5, source));
            assert(is_null_or::<i32>(source, 0));
            assert(row[0] == source[0]) by {
                reveal_with_fuel(evaluate, 1);
            }
        }
        keys_of_query_are_numbers(given);
        reversed_values_are_the_same(keys);
        rows_with_listed_numbers_are_kept(items, 0, 2, compared, keys);
        assert(rows_of_values(keys) =~~= listed_keys(given));
        assert(only_column() =~= first_column());
        assert(is_value_of_row(0, 2) == is_key_of_item());
        assert(items_with_listed_keys(items, given) == filter(items, seq![is_one_of(0, compared)]));
    }
    assert(sends_exactly(with_keys, items_with_listed_keys(items, given), item_types()));
    let columns = vec![1];
    proof {
        assert(read_columns(columns@) =~= second_column());
        assert(pick_columns(item_types(), columns@) =~= id_types());
    }
    let ids = pick_columns_of(with_keys, columns, Ghost(item_types()));

    // The plan reads the only column of the ids twice more.
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= first_column());
        assert(pick_columns(id_types(), columns@) =~= id_types());
    }
    let ids_read_again = pick_columns_of(ids, columns, Ghost(id_types()));
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= first_column());
        assert(pick_columns(id_types(), columns@) =~= id_types());
    }
    Ok(pick_columns_of(ids_read_again, columns, Ghost(id_types())))
}

/// The keys of the items whose id is one of the ids that `ids` sends.
fn keep_items_with_listed_ids(
    items: RecordBatchOperatorSpec,
    ids: RecordBatchOperatorSpec,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(id_rows): Ghost<Rows>,
) -> (keys: RecordBatchOperatorSpec)
    requires
        ids.worker_count() == items.worker_count(),
        sends_exactly(items, item_rows, item_types()),
        sends_exactly(ids, id_rows, id_types()),
    ensures
        keys.worker_count() == items.worker_count(),
        sends_exactly(
            keys,
            project(semi_join(item_rows, id_rows, has_listed_id()), first_column()),
            item_key_types(),
        ),
{
    let types = create_item_types();
    let types_of_ids = create_id_types();
    let (id_columns, columns_of_ids) = (vec![1], vec![0]);
    let columns = vec![0];
    proof {
        assert(sends_exactly(items, item_rows, types@));
        assert(sends_exactly(ids, id_rows, types_of_ids@));
        assert(id_columns@ =~= seq![1usize] && columns_of_ids@ =~= seq![0usize]);
        assert(equal_columns(id_columns@, types.len() as int, columns_of_ids@) =~= has_listed_id());
        assert(read_columns(columns@) =~= first_column());
        assert(pick_columns(types@, columns@) =~= item_key_types());
    }
    keep_rows_with_match(
        items,
        ids,
        (&types, &types_of_ids),
        (id_columns, columns_of_ids),
        columns,
    )
}

/// The items whose id is one of the ids that `ids` sends: the key of each, with a true mark.
fn find_items_with_listed_ids(
    items: RecordBatchOperatorSpec,
    ids: RecordBatchOperatorSpec,
    Ghost(item_rows): Ghost<Rows>,
    Ghost(id_rows): Ghost<Rows>,
) -> (listed: RecordBatchOperatorSpec)
    requires
        ids.worker_count() == items.worker_count(),
        sends_exactly(items, item_rows, item_types()),
        sends_exactly(ids, id_rows, id_types()),
    ensures
        listed.worker_count() == items.worker_count(),
        sends_exactly(listed, items_with_listed_ids(item_rows, id_rows), marked_item_types()),
{
    let keys = keep_items_with_listed_ids(items, ids, Ghost(item_rows), Ghost(id_rows));
    let outputs = vec![column(0), constant(ExecValue::Boolean(true))];
    assert(expression_views(outputs@) =~= key_and_true());
    let key_types = create_item_key_types();
    let marked_types = create_marked_item_types();
    compute_rows(keys, outputs, &key_types, &marked_types)
}

/// Of all customers, those who have in column `filter_column` the key of one of the rows that
/// `key_chain` sends, which have their keys in the first column.
fn select_customers_with_keys(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    key_chain: RecordBatchOperatorSpec,
    filter_column: usize,
    Ghost(key_rows): Ghost<Rows>,
    Ghost(key_types): Ghost<Seq<Type>>,
) -> (customers: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        key_chain.worker_count() == worker_count(*dispatcher),
        sends_exactly(key_chain, key_rows, key_types),
        key_types.len() > 0,
        key_types[0] == Type::Int32,
        filter_column < 2,
    ensures
        customers.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            customers,
            rows_with_keys(
                project(rows_of_tables(tables@)[3], customer_columns()),
                seq![key_rows],
                seq![0usize],
                seq![filter_column],
            ),
            customer_types(),
        ),
{
    proof {
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(rows_of_tables(tables@)[3] == table_rows(tables[3].rows_by_row_group()));
    }
    let columns = vec![0, 4];
    let types = create_customer_types();
    let key_chains = vec![key_chain];
    let key_columns = vec![0];
    let filter_columns = vec![filter_column];
    let ghost all_key_rows = seq![key_rows];
    let ghost all_key_types = seq![key_types];
    proof {
        assert(read_columns(columns@) =~= customer_columns());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![filter_column]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[3],
        columns,
        &types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(all_key_rows),
        Ghost(all_key_types),
    )
}

/// Of all sales, those that have in column `filter_column` the key of one of the rows that
/// `key_chain` sends, which have their keys in the first column, and that are on one of the
/// days that `days` sends. The keys of `key_chain` are the first filter, which is tested for
/// every sale of a row group that has such a day.
fn select_sales_with_keys(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    key_chain: RecordBatchOperatorSpec,
    days: RecordBatchOperatorSpec,
    filter_column: usize,
    Ghost(key_rows): Ghost<Rows>,
    Ghost(key_types): Ghost<Seq<Type>>,
    Ghost(day_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        key_chain.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(key_chain, key_rows, key_types),
        key_types.len() > 0,
        key_types[0] == Type::Int32,
        filter_column < 2,
        sends_exactly(days, day_rows, day_key_types()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sales,
            rows_with_keys(
                project(rows_of_tables(tables@)[1], sale_columns()),
                seq![key_rows, day_rows],
                seq![0usize, 0],
                seq![filter_column, 2],
            ),
            sale_types(),
        ),
{
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(rows_of_tables(tables@)[1] == table_rows(tables[1].rows_by_row_group()));
    }
    let columns = vec![4, 3, 0, 21];
    let types = create_sale_types();
    let key_chains = vec![key_chain, days];
    let key_columns = vec![0, 0];
    let filter_columns = vec![filter_column, 2];
    let ghost all_key_rows = seq![key_rows, day_rows];
    let ghost all_key_types = seq![key_types, day_key_types()];
    proof {
        assert(read_columns(columns@) =~= sale_columns());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
        assert(key_columns@ =~= seq![0usize, 0]);
        assert(filter_columns@ =~= seq![filter_column, 2]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[1],
        columns,
        &types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(all_key_rows),
        Ghost(all_key_types),
    )
}

/// Of all addresses, without their marks, those with the key that one of the sales that `sales`
/// sends has in its last column.
fn select_addresses_of_sales(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    sales: RecordBatchOperatorSpec,
    Ghost(sale_rows): Ghost<Rows>,
) -> (addresses: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(sales, sale_rows, sale_with_customer_types()),
    ensures
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            addresses,
            rows_with_keys(
                addresses_of_plan(rows_of_tables(tables@)),
                seq![sale_rows],
                seq![2usize],
                seq![0usize],
            ),
            address_types(),
        ),
{
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let columns = vec![0, 9, 6];
    let types = create_address_types();
    let key_chains = vec![sales];
    let key_columns = vec![2];
    let filter_columns = vec![0];
    let ghost key_rows = seq![sale_rows];
    let ghost key_types = seq![sale_with_customer_types()];
    proof {
        assert(read_columns(columns@) =~= address_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= types@);
        assert(key_columns@ =~= seq![2usize]);
        assert(filter_columns@ =~= seq![0usize]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[0],
        columns,
        &types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// The sales on the days.
fn join_sales_with_days(
    sales: RecordBatchOperatorSpec,
    days: RecordBatchOperatorSpec,
    Ghost(sale_rows): Ghost<Rows>,
    Ghost(day_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        sales.worker_count() == days.worker_count(),
        sends_exactly(sales, sale_rows, sale_types()),
        sends_exactly(days, day_rows, day_key_types()),
    ensures
        joined.worker_count() == sales.worker_count(),
        sends_exactly(joined, sales_on_days(sale_rows, day_rows), sale_on_day_types()),
{
    let types = create_sale_types();
    let types_of_days = create_day_key_types();
    let (keys, keys_of_days) = (vec![2], vec![0]);
    let (kept, kept_of_days) = (vec![0, 1, 3], vec![0]);
    proof {
        assert(equal_columns(keys@, 4, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 4, kept_of_days@) =~= sale_and_day());
        assert(pick_columns(types@, kept@) + pick_columns(types_of_days@, kept_of_days@)
            =~= sale_on_day_types());
    }
    join_on_equal_columns(
        sales,
        days,
        (&types, &types_of_days),
        (keys, keys_of_days),
        (kept, kept_of_days),
    )
}

/// The sales with the addresses of their customers.
fn join_sales_with_customers(
    sales: RecordBatchOperatorSpec,
    customers: RecordBatchOperatorSpec,
    Ghost(sale_rows): Ghost<Rows>,
    Ghost(customer_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        sales.worker_count() == customers.worker_count(),
        sends_exactly(sales, sale_rows, sale_on_day_types()),
        sends_exactly(customers, customer_rows, customer_types()),
    ensures
        joined.worker_count() == sales.worker_count(),
        sends_exactly(
            joined,
            sales_with_customers(sale_rows, customer_rows),
            sale_with_customer_types(),
        ),
{
    let types = create_sale_on_day_types();
    let types_of_customers = create_customer_types();
    let (keys, keys_of_customers) = (vec![0], vec![0]);
    let (kept, kept_of_customers) = (vec![1, 2], vec![1]);
    proof {
        assert(equal_columns(keys@, 4, keys_of_customers@) =~= is_customer_of_sale());
        assert(joined_columns(kept@, 4, kept_of_customers@) =~= sale_and_address());
        assert(pick_columns(types@, kept@) + pick_columns(types_of_customers@, kept_of_customers@)
            =~= sale_with_customer_types());
    }
    join_on_equal_columns(
        sales,
        customers,
        (&types, &types_of_customers),
        (keys, keys_of_customers),
        (kept, kept_of_customers),
    )
}

/// The sales to the addresses. The plan has the addresses first: they are the side that is
/// kept in memory.
fn join_addresses_with_sales(
    addresses: RecordBatchOperatorSpec,
    sales: RecordBatchOperatorSpec,
    Ghost(address_rows): Ghost<Rows>,
    Ghost(sale_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        addresses.worker_count() == sales.worker_count(),
        sends_exactly(addresses, address_rows, marked_address_types()),
        sends_exactly(sales, sale_rows, sale_with_customer_types()),
    ensures
        joined.worker_count() == sales.worker_count(),
        sends_exactly(joined, sales_to_addresses(address_rows, sale_rows), sale_to_address_types()),
{
    let types = create_marked_address_types();
    let types_of_sales = create_sale_with_customer_types();
    let (keys, keys_of_sales) = (vec![0], vec![2]);
    let (kept, kept_of_sales) = (vec![1, 2, 3], vec![0, 1]);
    proof {
        assert(equal_columns(keys@, 4, keys_of_sales@) =~= is_sale_to_address());
        assert(joined_columns(kept@, 4, kept_of_sales@) =~= address_and_sale());
        assert(pick_columns(types@, kept@) + pick_columns(types_of_sales@, kept_of_sales@)
            =~= sale_to_address_types());
    }
    join_keeping_first(
        addresses,
        sales,
        (&types, &types_of_sales),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    )
}

/// The sales to addresses with the marks of their items.
fn join_sales_with_items(
    sales: RecordBatchOperatorSpec,
    items: RecordBatchOperatorSpec,
    Ghost(sale_rows): Ghost<Rows>,
    Ghost(item_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        sales.worker_count() == items.worker_count(),
        sends_exactly(sales, sale_rows, sale_to_address_types()),
        sends_exactly(items, item_rows, marked_item_types()),
    ensures
        joined.worker_count() == sales.worker_count(),
        sends_exactly(joined, sales_with_items(sale_rows, item_rows), sale_with_item_types()),
{
    let types = create_sale_to_address_types();
    let types_of_items = create_marked_item_types();
    let (keys, keys_of_items) = (vec![3], vec![0]);
    let (kept, kept_of_items) = (vec![0, 1, 2, 4], vec![1]);
    proof {
        assert(equal_columns(keys@, 5, keys_of_items@) =~= is_item_of_sale());
        assert(joined_columns(kept@, 5, kept_of_items@) =~= sale_and_item_mark());
        assert(pick_columns(types@, kept@) + pick_columns(types_of_items@, kept_of_items@)
            =~= sale_with_item_types());
    }
    join_on_equal_columns(
        sales,
        items,
        (&types, &types_of_items),
        (keys, keys_of_items),
        (kept, kept_of_items),
    )
}

/// The zip, the city and the price of each sale to an address whose item has one of the keys
/// that `keys` sends. The sales are the side that is kept in memory.
fn join_sales_with_item_keys(
    sales: RecordBatchOperatorSpec,
    keys: RecordBatchOperatorSpec,
    Ghost(sale_rows): Ghost<Rows>,
    Ghost(key_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        sales.worker_count() == keys.worker_count(),
        sends_exactly(sales, sale_rows, sale_to_address_types()),
        sends_exactly(keys, key_rows, item_key_types()),
    ensures
        joined.worker_count() == keys.worker_count(),
        sends_exactly(joined, sales_with_item_keys(sale_rows, key_rows), price_types()),
{
    let types = create_sale_to_address_types();
    let types_of_keys = create_item_key_types();
    let (keys_of_sales, keys_of_items) = (vec![3], vec![0]);
    let (kept, kept_of_items) = (vec![0, 1, 4], Vec::new());
    proof {
        assert(equal_columns(keys_of_sales@, 5, keys_of_items@) =~= is_item_of_sale());
        assert(joined_columns(kept@, 5, kept_of_items@) =~= zip_city_and_price_of_sale());
        assert(pick_columns(types@, kept@) + pick_columns(types_of_keys@, kept_of_items@)
            =~= price_types());
    }
    join_keeping_first(
        sales,
        keys,
        (&types, &types_of_keys),
        (keys_of_sales, keys_of_items),
        (kept, kept_of_items),
    )
}

/// The addresses with a listed zip. The mark is only made for the addresses that can have one:
/// those whose zip starts with a text that the query lists.
fn find_addresses_at_listed_zips(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
    Ghost(all): Ghost<JoinedRows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        are_tables_of_plan(tables@),
        all == rows_of_plan(rows_of_tables(tables@), constants.rows()[0], functions@),
    ensures
        result matches Ok(addresses) ==> {
            &&& addresses.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                addresses,
                rows_of_listed_zips(all).addresses,
                marked_address_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let ghost plain = addresses_of_plan(rows_of_tables(tables@));
    let ghost all_with_starts = project(plain, address_and_start_of_zip(functions[0]));
    let ghost starts = in_reverse(starts_of_query(given));
    let texts = read_listed_starts(constants)?;
    let compared_texts = read_listed_starts(constants)?;
    let has_listed_start = compare_with_listed_texts(
        3,
        compared_texts,
        Ghost(starts_of_query(given)),
    );
    let can_be = vec![has_listed_start];
    let listed = vec![column(3)];
    proof {
        assert(expression_views(can_be@) =~= can_be_listed(starts));
        assert(expression_views(listed@) =~= is_listed_address());
    }
    let all_addresses = scan_addresses(dispatcher, tables);
    let with_starts = add_starts_of_zips(all_addresses, &functions[0], Ghost(plain));
    let types_with_start = create_address_with_start_types();
    let candidates = keep_rows(with_starts, can_be, &types_with_start);
    let ghost candidate_rows = filter(all_with_starts, can_be_listed(starts));
    assert(sends_exactly(candidates, candidate_rows, address_with_start_types()));
    let marked = mark_addresses(candidates, texts, Ghost(candidate_rows), Ghost(given));
    let marked_types = create_marked_address_types();
    let listed_addresses = keep_rows(marked, listed, &marked_types);
    proof {
        starts_of_zips_are_texts(plain, functions[0]);
        starts_of_query_are_texts(given);
        reversed_values_are_the_same(starts_of_query(given));
        listed_are_among_those_that_can_be(all_with_starts, starts, given);
    }
    Ok(listed_addresses)
}

/// The sales of the quarter to the customers at listed zips, with the first three joins of the
/// plan. `addresses` sends the addresses with a listed zip, and both chains of `customers` the
/// customers at them: the first for the scan of the sales, which has to know their keys, and
/// the second for the join. The chains of `days` are for the same two.
fn join_sales_to_listed_zips(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    (addresses, customers_with_keys, customers): (
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
        RecordBatchOperatorSpec,
    ),
    (days_with_keys, days): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    Ghost(all): Ghost<JoinedRows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        all.sales == project(rows_of_tables(tables@)[1], sale_columns()),
        addresses.worker_count() == worker_count(*dispatcher),
        customers_with_keys.worker_count() == worker_count(*dispatcher),
        customers.worker_count() == worker_count(*dispatcher),
        days_with_keys.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(addresses, rows_of_listed_zips(all).addresses, marked_address_types()),
        sends_exactly(customers_with_keys, rows_of_listed_zips(all).customers, customer_types()),
        sends_exactly(customers, rows_of_listed_zips(all).customers, customer_types()),
        sends_exactly(days_with_keys, all.days, day_key_types()),
        sends_exactly(days, all.days, day_key_types()),
    ensures
        joined.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            joined,
            rows_of_listed_zips(all).sales_to_addresses(),
            sale_to_address_types(),
        ),
{
    let ghost kept = rows_of_listed_zips(all);
    let sales = select_sales_with_keys(
        dispatcher,
        tables,
        customers_with_keys,
        days_with_keys,
        0,
        Ghost(kept.customers),
        Ghost(customer_types()),
        Ghost(all.days),
    );
    assert(sends_exactly(sales, kept.sales, sale_types()));
    let on_days = join_sales_with_days(sales, days, Ghost(kept.sales), Ghost(all.days));
    let with_customers = join_sales_with_customers(
        on_days,
        customers,
        Ghost(sales_on_days(kept.sales, all.days)),
        Ghost(kept.customers),
    );
    join_addresses_with_sales(
        addresses,
        with_customers,
        Ghost(kept.addresses),
        Ghost(kept.sales_with_customers()),
    )
}

/// The sales of the quarter to listed zips, with the first three joins of the plan. `addresses`
/// sends the addresses with a listed zip. They are read twice, by the scan of the customers and
/// by the join with the sales, and so are the customers at them, by the scan of the sales and
/// by the join with the sales.
fn find_sales_to_addresses_at_listed_zips(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    addresses: RecordBatchOperatorSpec,
    (days_with_keys, days): (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    Ghost(all): Ghost<JoinedRows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        all.sales == project(rows_of_tables(tables@)[1], sale_columns()),
        all.customers == project(rows_of_tables(tables@)[3], customer_columns()),
        addresses.worker_count() == worker_count(*dispatcher),
        days_with_keys.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(addresses, rows_of_listed_zips(all).addresses, marked_address_types()),
        sends_exactly(days_with_keys, all.days, day_key_types()),
        sends_exactly(days, all.days, day_key_types()),
    ensures
        joined.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            joined,
            rows_of_listed_zips(all).sales_to_addresses(),
            sale_to_address_types(),
        ),
{
    let ghost kept = rows_of_listed_zips(all);
    let (mut address_readers, shared_addresses) = share_rows(addresses, 2);
    let ghost all_address_readers = address_readers@;
    let addresses_of_sales = address_readers.pop().unwrap();
    let addresses_with_keys = address_readers.pop().unwrap();
    proof {
        assert(addresses_of_sales == all_address_readers[1]);
        assert(addresses_with_keys == all_address_readers[0]);
        assert(sends_exactly(addresses_of_sales, kept.addresses, marked_address_types()));
        assert(sends_exactly(addresses_with_keys, kept.addresses, marked_address_types()));
    }

    // The customers at one of them.
    let customers = select_customers_with_keys(
        dispatcher,
        tables,
        addresses_with_keys,
        1,
        Ghost(kept.addresses),
        Ghost(marked_address_types()),
    );
    assert(sends_exactly(customers, kept.customers, customer_types()));
    let (mut customer_readers, shared_customers) = share_rows(customers, 2);
    let ghost all_customer_readers = customer_readers@;
    let customers_of_sales = customer_readers.pop().unwrap();
    let customers_with_keys = customer_readers.pop().unwrap();
    proof {
        assert(customers_of_sales == all_customer_readers[1]);
        assert(customers_with_keys == all_customer_readers[0]);
        assert(sends_exactly(customers_of_sales, kept.customers, customer_types()));
        assert(sends_exactly(customers_with_keys, kept.customers, customer_types()));
    }

    // The sales of the quarter to one of these customers, with the joins.
    let to_addresses = join_sales_to_listed_zips(
        dispatcher,
        tables,
        (addresses_of_sales, customers_with_keys, customers_of_sales),
        (days_with_keys, days),
        Ghost(all),
    );

    // The customers read the addresses, so the addresses come after them.
    let with_shared_customers = run_with_source(shared_customers, to_addresses);
    run_with_source(shared_addresses, with_shared_customers)
}

/// Joins the sales with the keys of all items that the plan reads.
fn join_sales_with_plan_items(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    sales: RecordBatchOperatorSpec,
    Ghost(sale_rows): Ghost<Rows>,
) -> (prices: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(sales, sale_rows, sale_to_address_types()),
    ensures
        prices.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            prices,
            sales_with_item_keys(
                sale_rows,
                project(items_of_plan(rows_of_tables(tables@)), first_column()),
            ),
            price_types(),
        ),
{
    // The last join of the plan, with the keys of the items only.
    let items = scan_items(dispatcher, tables);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= first_column());
        assert(pick_columns(item_types(), columns@) =~= item_key_types());
    }
    let item_keys = pick_columns_of(items, columns, Ghost(item_types()));
    join_sales_with_item_keys(
        sales,
        item_keys,
        Ghost(sale_rows),
        Ghost(project(items_of_plan(rows_of_tables(tables@)), first_column())),
    )
}

/// The first part: the zips, cities and prices of the sales to listed zips.
fn find_sales_to_listed_zips(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
    days_with_keys: RecordBatchOperatorSpec,
    days_of_sales: RecordBatchOperatorSpec,
    Ghost(all): Ghost<JoinedRows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        are_tables_of_plan(tables@),
        all == rows_of_plan(rows_of_tables(tables@), constants.rows()[0], functions@),
        days_with_keys.worker_count() == worker_count(*dispatcher),
        days_of_sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(days_with_keys, all.days, day_key_types()),
        sends_exactly(days_of_sales, all.days, day_key_types()),
    ensures
        result matches Ok(prices) ==> {
            &&& prices.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                prices,
                sales_with_item_keys(
                    rows_of_listed_zips(all).sales_to_addresses(),
                    project(items_of_plan(rows_of_tables(tables@)), first_column()),
                ),
                price_types(),
            )
        },
{
    let ghost kept = rows_of_listed_zips(all);
    let listed_addresses = find_addresses_at_listed_zips(
        dispatcher,
        constants,
        tables,
        functions,
        Ghost(all),
    )?;
    let to_addresses = find_sales_to_addresses_at_listed_zips(
        dispatcher,
        tables,
        listed_addresses,
        (days_with_keys, days_of_sales),
        Ghost(all),
    );

    Ok(join_sales_with_plan_items(dispatcher, tables, to_addresses, Ghost(kept.sales_to_addresses())))
}

/// The second part: the zips, cities and prices of the counted sales that are not to a listed
/// zip. The items with a listed id are read twice, by the scan of the sales and by the last
/// join; so are their sales, by the scan of the customers and by the join with them; and so
/// are these sales with the addresses of their customers, by the scan of the addresses and by
/// the join with them.
fn find_sales_of_listed_items(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
    days_with_keys: RecordBatchOperatorSpec,
    days_of_sales: RecordBatchOperatorSpec,
    Ghost(all): Ghost<JoinedRows>,
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        are_tables_of_plan(tables@),
        forall|row: Row| #[trigger]
            rows_of_tables(tables@)[5].count(row) > 0 ==> accepts_row(5, row),
        all == rows_of_plan(rows_of_tables(tables@), constants.rows()[0], functions@),
        days_with_keys.worker_count() == worker_count(*dispatcher),
        days_of_sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(days_with_keys, all.days, day_key_types()),
        sends_exactly(days_of_sales, all.days, day_key_types()),
    ensures
        result matches Ok(prices) ==> {
            &&& prices.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                prices,
                project(
                    filter(
                        rows_of_listed_items(
                            addresses_of_plan(rows_of_tables(tables@)),
                            all,
                            listed_items_of_plan(rows_of_tables(tables@), constants.rows()[0]),
                            constants.rows()[0],
                            functions[0],
                        ).sales_with_items(),
                        is_counted_elsewhere(),
                    ),
                    zip_city_and_price(),
                ),
                price_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let ghost all_tables = rows_of_tables(tables@);
    let ghost plain = addresses_of_plan(all_tables);
    let ghost item_rows = items_of_plan(all_tables);
    let ghost id_rows = ids_of_plan(all_tables, given);
    let ghost listed = listed_items_of_plan(all_tables, given);
    let ghost kept = rows_of_listed_items(plain, all, listed, given, functions[0]);
    let texts = read_listed_starts(constants)?;
    let marks = vec![column(2), column(4)];
    let to_listed_zip = vec![column(2)];
    let no = vec![constant(ExecValue::Boolean(false))];
    proof {
        assert(expression_views(marks@) =~= seq![Expression::Column(2), Expression::Column(4)]);
        assert(expression_views(to_listed_zip@) =~= seq![Expression::Column(2)]);
        assert(expression_views(no@) =~= seq![Expression::Constant(Value::Boolean(false))]);
    }
    let not_to_listed_zip = case(to_listed_zip, no, constant(ExecValue::Boolean(true)));
    assert(not_to_listed_zip@ == is_not_to_listed_zip());
    let counted = vec![not_to_listed_zip, or(marks)];
    assert(expression_views(counted@) =~= is_counted_elsewhere());

    // The items with a listed id.
    let ids = find_listed_ids(dispatcher, constants, tables)?;
    let items = scan_items(dispatcher, tables);
    let listed_items = find_items_with_listed_ids(items, ids, Ghost(item_rows), Ghost(id_rows));
    let (mut item_readers, shared_items) = share_rows(listed_items, 2);
    let ghost all_item_readers = item_readers@;
    let items_of_sales = item_readers.pop().unwrap();
    let items_with_keys = item_readers.pop().unwrap();
    proof {
        assert(items_of_sales == all_item_readers[1]);
        assert(items_with_keys == all_item_readers[0]);
        assert(sends_exactly(items_of_sales, listed, marked_item_types()));
        assert(sends_exactly(items_with_keys, listed, marked_item_types()));
    }

    // The sales of the quarter of one of these items.
    let sales = select_sales_with_keys(
        dispatcher,
        tables,
        items_with_keys,
        days_with_keys,
        1,
        Ghost(listed),
        Ghost(marked_item_types()),
        Ghost(all.days),
    );
    assert(sends_exactly(sales, kept.sales, sale_types()));
    let on_days = join_sales_with_days(sales, days_of_sales, Ghost(kept.sales), Ghost(all.days));
    let ghost day_rows = listed_on_days(all, listed);
    let (mut sale_readers, shared_sales) = share_rows(on_days, 2);
    let ghost all_sale_readers = sale_readers@;
    let sales_of_customers = sale_readers.pop().unwrap();
    let sales_with_customer_keys = sale_readers.pop().unwrap();
    proof {
        assert(sales_of_customers == all_sale_readers[1]);
        assert(sales_with_customer_keys == all_sale_readers[0]);
        assert(sends_exactly(sales_of_customers, day_rows, sale_on_day_types()));
        assert(sends_exactly(sales_with_customer_keys, day_rows, sale_on_day_types()));
    }

    // Their customers.
    let customers = select_customers_with_keys(
        dispatcher,
        tables,
        sales_with_customer_keys,
        0,
        Ghost(day_rows),
        Ghost(sale_on_day_types()),
    );
    assert(sends_exactly(customers, kept.customers, customer_types()));
    let with_customers = join_sales_with_customers(
        sales_of_customers,
        customers,
        Ghost(day_rows),
        Ghost(kept.customers),
    );
    let ghost customer_rows = listed_with_customers(all, listed);
    let (mut customer_readers, shared_customers) = share_rows(with_customers, 2);
    let ghost all_customer_readers = customer_readers@;
    let sales_of_addresses = customer_readers.pop().unwrap();
    let sales_with_address_keys = customer_readers.pop().unwrap();
    proof {
        assert(sales_of_addresses == all_customer_readers[1]);
        assert(sales_with_address_keys == all_customer_readers[0]);
        assert(sends_exactly(sales_of_addresses, customer_rows, sale_with_customer_types()));
        assert(sends_exactly(sales_with_address_keys, customer_rows, sale_with_customer_types()));
    }

    // The addresses of these customers, with their marks, and the last two joins of the plan.
    let addresses = select_addresses_of_sales(
        dispatcher,
        tables,
        sales_with_address_keys,
        Ghost(customer_rows),
    );
    let ghost address_rows = addresses_of_listed_items(plain, all, listed);
    let with_starts = add_starts_of_zips(addresses, &functions[0], Ghost(address_rows));
    let marked = mark_addresses(
        with_starts,
        texts,
        Ghost(project(address_rows, address_and_start_of_zip(functions[0]))),
        Ghost(given),
    );
    assert(sends_exactly(marked, kept.addresses, marked_address_types()));
    let to_addresses = join_addresses_with_sales(
        marked,
        sales_of_addresses,
        Ghost(kept.addresses),
        Ghost(customer_rows),
    );
    assert(kept.sales_with_customers() == customer_rows);
    assert(sends_exactly(to_addresses, kept.sales_to_addresses(), sale_to_address_types()));
    let with_items = join_sales_with_items(
        to_addresses,
        items_of_sales,
        Ghost(kept.sales_to_addresses()),
        Ghost(listed),
    );
    assert(sends_exactly(with_items, kept.sales_with_items(), sale_with_item_types()));
    let joined_types = create_sale_with_item_types();
    let counted_sales = keep_rows(with_items, counted, &joined_types);
    let columns = vec![0, 1, 3];
    proof {
        assert(read_columns(columns@) =~= zip_city_and_price());
        assert(pick_columns(sale_with_item_types(), columns@) =~= price_types());
    }
    let prices = pick_columns_of(counted_sales, columns, Ghost(sale_with_item_types()));

    // Each of the three is read by the scan that comes after it, so the first comes last.
    let with_shared_customers = run_with_source(shared_customers, prices);
    let with_shared_sales = run_with_source(shared_sales, with_shared_customers);
    Ok(run_with_source(shared_items, with_shared_sales))
}

/// The sum of the prices of the counted sales for each zip and city, and the first of them, as
/// many as the query asks for.
fn sum_prices_by_zip_and_city(
    prices: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(rows): Ghost<Rows>,
) -> (first: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        sends_exactly(prices, rows, price_types()),
    ensures
        first.worker_count() == prices.worker_count(),
        sends_in_order(first, first_sums(rows, constants.rows()[0]), answer_types()),
{
    let ghost given = constants.rows()[0];
    let row_count = read_count_constant(constants, 21);
    let offset = read_count_constant(constants, 22);
    let types = create_price_types();
    let keys = vec![0, 1];
    let sums = vec![GroupFunction::Sum(2)];
    proof {
        assert(read_columns(keys@) =~= zip_and_city());
        assert(group_functions(sums@, types@) =~= seq![sum_of_prices()]);
        assert(group_types(types@, keys@, sums@) =~= answer_types());
    }
    let groups = group_rows(prices, keys, sums, &types);
    let columns = vec![0, 1, 2];
    proof {
        assert(read_columns(columns@) =~= all_three_columns());
        assert(pick_columns(answer_types(), columns@) =~= answer_types());
    }
    let sums_of_groups = pick_columns_of(groups, columns, Ghost(answer_types()));
    assert(sends_exactly(sums_of_groups, sums_by_zip_and_city(rows), answer_types()));
    let order = vec![OrderBy::new(0, false, false), OrderBy::new(1, false, false)];
    assert(sort_keys(order@) =~= by_zip_and_city());
    sort_and_limit_rows(sums_of_groups, order, row_count, offset, Ghost(answer_types()))
}

/// The whole plan, unless a constant of the query cannot be read.
fn answer_in_two_parts(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
) -> (result: Result<RecordBatchOperatorSpec, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        accepts_functions(functions@),
        are_tables_of_plan(tables@),
        forall|row: Row| #[trigger]
            rows_of_tables(tables@)[5].count(row) > 0 ==> accepts_row(5, row),
    ensures
        result matches Ok(answer) ==> sends_in_order(
            answer,
            first_sums_of_plan(rows_of_tables(tables@), constants.rows()[0], functions@),
            answer_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    let ghost all = rows_of_plan(all_tables, given, functions@);
    let ghost plain = addresses_of_plan(all_tables);
    let ghost prices_to_listed_zips = sales_with_item_keys(
        rows_of_listed_zips(all).sales_to_addresses(),
        project(items_of_plan(all_tables), first_column()),
    );
    let ghost prices_of_listed_items = project(
        filter(
            rows_of_listed_items(
                plain,
                all,
                listed_items_of_plan(all_tables, given),
                given,
                functions[0],
            ).sales_with_items(),
            is_counted_elsewhere(),
        ),
        zip_city_and_price(),
    );
    proof {
        counted_prices_are_in_two_parts(all_tables, given, functions@);
    }

    // The days of the quarter have four readers: in each part, the scan of the sales, which has
    // to know their keys, and the join of the sales with them.
    let days = find_days_of_quarter(dispatcher, constants, tables);
    let (mut day_readers, shared_days) = share_rows(days, 4);
    let ghost all_day_readers = day_readers@;
    let days_of_listed_items = day_readers.pop().unwrap();
    let days_with_keys_of_listed_items = day_readers.pop().unwrap();
    let days_of_listed_zips = day_readers.pop().unwrap();
    let days_with_keys_of_listed_zips = day_readers.pop().unwrap();
    proof {
        assert(days_of_listed_items == all_day_readers[3]);
        assert(days_with_keys_of_listed_items == all_day_readers[2]);
        assert(days_of_listed_zips == all_day_readers[1]);
        assert(days_with_keys_of_listed_zips == all_day_readers[0]);
        assert(sends_exactly(days_of_listed_items, all.days, day_key_types()));
        assert(sends_exactly(days_with_keys_of_listed_items, all.days, day_key_types()));
        assert(sends_exactly(days_of_listed_zips, all.days, day_key_types()));
        assert(sends_exactly(days_with_keys_of_listed_zips, all.days, day_key_types()));
    }

    let to_listed_zips = find_sales_to_listed_zips(
        dispatcher,
        constants,
        tables,
        functions,
        days_with_keys_of_listed_zips,
        days_of_listed_zips,
        Ghost(all),
    )?;
    let of_listed_items = find_sales_of_listed_items(
        dispatcher,
        constants,
        tables,
        functions,
        days_with_keys_of_listed_items,
        days_of_listed_items,
        Ghost(all),
    )?;
    proof {
        assert(sends_exactly(to_listed_zips, prices_to_listed_zips, price_types()));
        assert(sends_exactly(of_listed_items, prices_of_listed_items, price_types()));
    }
    let types = create_price_types();
    let prices = unite_rows(to_listed_zips, of_listed_items, &types);
    let ghost price_rows = prices_of_plan(all_tables, given, functions@);
    assert(sends_exactly(prices, price_rows, price_types()));
    let first = sum_prices_by_zip_and_city(prices, constants, Ghost(price_rows));
    Ok(run_with_source(shared_days, first))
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
        tables[5] == tables[4],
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
        plan_is_first_sums(all_tables, given, functions@);
        assert(all_tables[5] == table_rows(tables[5].rows_by_row_group()));
        each_row_is_in_a_row_group(tables[5].rows_by_row_group(), |row: Row| accepts_row(5, row));
    }
    match answer_in_two_parts(dispatcher, constants, tables, functions) {
        Ok(first) => return_in_order(
            first,
            Ghost(first_sums_of_plan(all_tables, given, functions@)),
            Ghost(answer_types()),
        ),
        Err(_) => fail_plan(dispatcher, "a constant of the query cannot be read"),
    }
}

} // verus!
