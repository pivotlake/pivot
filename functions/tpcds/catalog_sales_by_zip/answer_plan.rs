//! The chain that runs in place of the plan. The plan joins every sale of the quarter with its
//! customer and the address of the customer, and then keeps the sales that count: those to a
//! listed address, and those with a high price. Here the counted sales are found in two parts
//! that have no sale in common, each with the joins of the plan on fewer rows:
//!
//! - the sales to listed addresses, starting from the addresses: the listed addresses, the
//!   customers at one of them, and the sales of the quarter to one of those customers,
//! - the other sales, starting from the price: the sales of the quarter with a high price, their
//!   customers, and the addresses of those.
//!
//! The scans of the customers, the sales and the addresses only send the rows with a key of the
//! rows before them.

mod column_types;
mod high_priced_sales;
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
mod listed_addresses;
mod lost_rows_of_both;
mod lost_rows_of_filters;
mod mark_with_listed;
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
mod unread_columns;

use self::column_types::{
    address_sale_types, address_types, address_with_start_types, answer_types,
    create_address_sale_types, create_address_types, create_address_with_start_types,
    create_customer_sale_types, create_customer_types, create_day_key_types,
    create_marked_address_types, create_sale_types, create_zip_and_price_types,
    customer_sale_types, customer_types, day_key_types, marked_address_types, sale_types,
    zip_and_price_types,
};
use self::high_priced_sales::{
    addresses_of_high_priced, high_priced_on_days, high_priced_to_customers, rows_of_high_priced,
    rows_of_high_priced_make_the_counted_elsewhere,
};
use self::kit_call::{call_function, columns_and_call};
use self::kit_expression::{
    ExecExpression, case, column, compare, constant, expression_views, or, read_constant,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{equal_columns, join_on_equal_columns, joined_columns};
use self::kit_join_order::{project_both, projected_rows_have_all_columns};
use self::kit_join_sides::join_keeping_first;
use self::kit_lost_rows::find_source_of_projected;
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::{ExecValue, read_count_constant, read_int32_constant};
use self::listed_addresses::{
    listed_are_among_those_that_can_be, prices_are_of_sales_to_addresses, rows_of_listed,
    rows_of_listed_make_the_sales_to_listed, sales_to_listed_are_all_counted,
};
use self::lost_rows_of_filters::filter_is_in_two_parts;
use self::mark_with_listed::{
    compare_with_listed_texts, in_reverse, is_listed_value, is_one_of, mark_rows_with_listed_texts,
    reversed_values_are_the_same, rows_of_values, rows_with_marks,
};
use self::page_select_for_plan::{rows_with_keys, select_rows_with_keys};
use self::plan_parts::{
    JoinedRows, address_and_mark, address_and_price, address_and_start_of_zip, address_columns,
    addresses_with_marks, by_zip, customer_columns, day_columns, days_of_quarter,
    first_sums_by_zip, first_sums_of_plan, is_counted, is_day_of_sale, is_equal, is_high_price,
    is_in_quarter, is_listed_start, is_listed_state, is_sale_to_address, is_sale_to_customer,
    key_of_day, listed_starts, marked_addresses, prices_to_addresses, rows_of_plan, sale_and_day,
    sale_columns, sales_on_days, sales_to_addresses, sales_to_customers, starts_of_query,
    sum_of_prices, sums_by_zip, zip_and_price, zip_and_price_of_pair, zip_and_sum, zip_only,
    zip_state_mark_and_price,
};
use self::row_values::{
    are_values_of_query, can_be_listed, have_values, is_counted_elsewhere, is_high_priced_sale,
    is_listed, is_listed_address, is_not_to_listed, is_price, is_sale_to_listed, is_text_or_null,
    marked_addresses_have_values, sale_is_to_listed_or_not,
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
use sql_semantics::pipeline::column_value::{Decimal, has_scale, is_null_or, only_returns};
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::{CompareType, Expression, evaluate, evaluate_operands};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::operator::{filter, passes_all, project, read_columns, union_all};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is the first sums by zip of the counted sales.
proof fn plan_is_first_sums(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == first_sums_of_plan(
            tables,
            constants,
            functions,
        ),
{
}

/// Whether these are the four tables of the plan, with the types that pivot says they have.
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

/// The rows that the joins read have the values that pivot says the tables have.
proof fn rows_of_plan_have_values(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    requires
        forall|row: Row| #[trigger] tables[0].count(row) > 0 ==> accepts_row(0, row),
        forall|row: Row| #[trigger] tables[2].count(row) > 0 ==> accepts_row(2, row),
    ensures
        have_values(rows_of_plan(tables, constants, functions)),
{
    let all = rows_of_plan(tables, constants, functions);
    let addresses = addresses_of_plan(tables);
    assert forall|address: Row| #[trigger] addresses.count(address) > 0 implies address.len() == 3
        && is_text_or_null(address[2]) by {
        let source = find_source_of_projected(tables[0], address_columns(), address);
        assert(accepts_row(0, source));
        assert(is_null_or::<&[u8]>(source, 8));
        assert(address[2] == source[8]) by {
            reveal_with_fuel(evaluate, 1);
        }
    }
    marked_addresses_have_values(addresses, constants, functions[0]);
    projected_rows_have_all_columns(tables[1], customer_columns());
    assert forall|sale: Row| #[trigger] all.sales.count(sale) > 0 implies sale.len() == 3 && (
    sale[1] is Null || is_price(sale[1])) by {
        let source = find_source_of_projected(tables[2], sale_columns(), sale);
        assert(accepts_row(2, source));
        assert(is_null_or::<Decimal>(source, 21) && has_scale(source, 21, 2));
        assert(sale[1] == source[21]) by {
            reveal_with_fuel(evaluate, 1);
        }
    }
    projected_rows_have_all_columns(
        filter(project(tables[3], day_columns()), is_in_quarter(constants)),
        key_of_day(),
    );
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

/// The counted sales are those to listed addresses that the first part makes, and those not to
/// a listed address that the second part makes.
proof fn counted_sales_are_in_two_parts(
    addresses: Rows,
    all: JoinedRows,
    constants: Row,
    function: PivotFunction,
)
    requires
        all.addresses == marked_addresses(addresses, constants, function),
        have_values(all),
        are_values_of_query(constants),
    ensures
        filter(all.sales_to_addresses(), is_counted(constants)) == union_all(
            filter(rows_of_listed(all, constants).sales_to_addresses(), is_counted(constants)),
            filter(
                rows_of_high_priced(addresses, all, constants, function).sales_to_addresses(),
                is_counted_elsewhere(constants),
            ),
        ),
{
    let joined = all.sales_to_addresses();
    rows_of_listed_make_the_sales_to_listed(all, constants);
    rows_of_high_priced_make_the_counted_elsewhere(addresses, all, constants, function);
    assert forall|row: Row|
        #![trigger joined.count(row)]
        joined.count(row) > 0 implies passes_all(is_sale_to_listed(constants), row) != passes_all(
        seq![is_not_to_listed(constants)],
        row,
    ) by {
        sale_is_to_listed_or_not(row, constants);
    }
    filter_is_in_two_parts(
        joined,
        is_sale_to_listed(constants),
        seq![is_not_to_listed(constants)],
        is_counted(constants),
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
                project(rows_of_tables(tables@)[3], day_columns()),
                constants.rows()[0],
            ),
            day_key_types(),
        ),
{
    let ghost given = constants.rows()[0];
    proof {
        assert(accepts_table_types(3, tables[3].column_types()));
        assert(rows_of_tables(tables@)[3] == table_rows(tables[3].rows_by_row_group()));
    }
    let columns = vec![0, 10, 6];
    let types = vec![Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= day_columns());
        assert(pick_columns(tables[3].column_types(), columns@) =~= types@);
    }
    let all_days = scan_rows(dispatcher, &tables[3], columns);
    let conditions = vec![
        compare(column(1), CompareType::Equal, constant(read_int32_constant(constants, 0))),
        compare(column(2), CompareType::Equal, constant(read_int32_constant(constants, 1))),
    ];
    assert(expression_views(conditions@) =~= is_in_quarter(given));
    let in_quarter = keep_rows(all_days, conditions, &types);
    let columns = vec![0];
    proof {
        assert(read_columns(columns@) =~= key_of_day());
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
    let columns = vec![0, 9, 8];
    proof {
        assert(read_columns(columns@) =~= address_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= address_types());
    }
    scan_rows(dispatcher, &tables[0], columns)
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

/// Whether the state in column `state` is one of the three that the query lists.
fn read_listed_states(constants: &RecordBatch, state: usize) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        result matches Ok(expression) ==> expression@ == is_listed_state(
            state as int,
            constants.rows()[0],
        ),
{
    let ghost given = constants.rows()[0];
    let first = read_constant(constants, 12, &Type::Utf8)?;
    let second = read_constant(constants, 13, &Type::Utf8)?;
    let third = read_constant(constants, 14, &Type::Utf8)?;
    let comparisons = vec![
        compare(column(state), CompareType::Equal, first),
        compare(column(state), CompareType::Equal, second),
        compare(column(state), CompareType::Equal, third),
    ];
    assert(expression_views(comparisons@) =~= seq![
        is_equal(state as int, Expression::Constant(given[12])),
        is_equal(state as int, Expression::Constant(given[13])),
        is_equal(state as int, Expression::Constant(given[14])),
    ]);
    Ok(or(comparisons))
}

/// Whether the price in column `price` is above the one that the query gives.
fn read_high_price(constants: &RecordBatch, price: usize) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        result matches Ok(expression) ==> expression@ == is_high_price(
            price as int,
            constants.rows()[0],
        ),
{
    let bound = read_constant(constants, 11, &Type::Decimal { precision: 7, scale: 2 })?;
    Ok(compare(column(price), CompareType::Greater, bound))
}

/// Whether the mark in column `mark` is true or the state in column `state` is listed.
fn read_listed(constants: &RecordBatch, mark: usize, state: usize) -> (result: Result<
    ExecExpression,
    UnaryError,
>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        result matches Ok(expression) ==> expression@ == is_listed(
            mark as int,
            state as int,
            constants.rows()[0],
        ),
{
    let ghost given = constants.rows()[0];
    let either = vec![column(mark), read_listed_states(constants, state)?];
    assert(expression_views(either@) =~= seq![
        Expression::Column(mark as int),
        is_listed_state(state as int, given),
    ]);
    Ok(or(either))
}

/// Whether a sale to an address counts.
fn read_counted(constants: &RecordBatch) -> (result: Result<ExecExpression, UnaryError>)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        result matches Ok(expression) ==> expression@ == is_counted(constants.rows()[0])[0],
{
    let ghost given = constants.rows()[0];
    let any = vec![
        column(2),
        read_high_price(constants, 3)?,
        read_listed_states(constants, 1)?,
    ];
    assert(expression_views(any@) =~= seq![
        Expression::Column(2),
        is_high_price(3, given),
        is_listed_state(1, given),
    ]);
    Ok(or(any))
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
                project(rows_of_tables(tables@)[1], customer_columns()),
                seq![key_rows],
                seq![0usize],
                seq![filter_column],
            ),
            customer_types(),
        ),
{
    proof {
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(rows_of_tables(tables@)[1] == table_rows(tables[1].rows_by_row_group()));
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
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![filter_column]);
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

/// Of all sales, those to one of the customers that `customers` sends on one of the days that
/// `days` sends. The customers are the first filter, which is tested for every sale of a row
/// group that has such a day.
fn select_sales_to_customers(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    customers: RecordBatchOperatorSpec,
    days: RecordBatchOperatorSpec,
    Ghost(customer_rows): Ghost<Rows>,
    Ghost(day_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        customers.worker_count() == worker_count(*dispatcher),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(customers, customer_rows, customer_types()),
        sends_exactly(days, day_rows, day_key_types()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sales,
            rows_with_keys(
                project(rows_of_tables(tables@)[2], sale_columns()),
                seq![customer_rows, day_rows],
                seq![0usize, 0],
                seq![0usize, 2],
            ),
            sale_types(),
        ),
{
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(rows_of_tables(tables@)[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let columns = vec![3, 21, 0];
    let types = create_sale_types();
    let key_chains = vec![customers, days];
    let key_columns = vec![0, 0];
    let filter_columns = vec![0, 2];
    let ghost key_rows = seq![customer_rows, day_rows];
    let ghost key_types = seq![customer_types(), day_key_types()];
    proof {
        assert(read_columns(columns@) =~= sale_columns());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
        assert(key_columns@ =~= seq![0usize, 0]);
        assert(filter_columns@ =~= seq![0usize, 2]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[2],
        columns,
        &types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// Of all sales, those on one of the days that `days` sends.
fn select_sales_on_days(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    days: RecordBatchOperatorSpec,
    Ghost(day_rows): Ghost<Rows>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        days.worker_count() == worker_count(*dispatcher),
        sends_exactly(days, day_rows, day_key_types()),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sales,
            rows_with_keys(
                project(rows_of_tables(tables@)[2], sale_columns()),
                seq![day_rows],
                seq![0usize],
                seq![2usize],
            ),
            sale_types(),
        ),
{
    proof {
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(rows_of_tables(tables@)[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let columns = vec![3, 21, 0];
    let types = create_sale_types();
    let key_chains = vec![days];
    let key_columns = vec![0];
    let filter_columns = vec![2];
    let ghost key_rows = seq![day_rows];
    let ghost key_types = seq![day_key_types()];
    proof {
        assert(read_columns(columns@) =~= sale_columns());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
        assert(key_columns@ =~= seq![0usize]);
        assert(filter_columns@ =~= seq![2usize]);
    }
    select_rows_with_keys(
        dispatcher,
        &tables[2],
        columns,
        &types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    )
}

/// Of all addresses, without their marks, those with the key that one of the sales that `sales`
/// sends has in its first column.
fn select_addresses_of_sales(
    dispatcher: &DataFlowDispatcher,
    tables: &[Arc<ParquetTable>],
    sales: RecordBatchOperatorSpec,
    Ghost(sale_rows): Ghost<Rows>,
) -> (addresses: RecordBatchOperatorSpec)
    requires
        are_tables_of_plan(tables@),
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(sales, sale_rows, customer_sale_types()),
    ensures
        addresses.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            addresses,
            rows_with_keys(
                addresses_of_plan(rows_of_tables(tables@)),
                seq![sale_rows],
                seq![0usize],
                seq![0usize],
            ),
            address_types(),
        ),
{
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(rows_of_tables(tables@)[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let columns = vec![0, 9, 8];
    let types = create_address_types();
    let key_chains = vec![sales];
    let key_columns = vec![0];
    let filter_columns = vec![0];
    let ghost key_rows = seq![sale_rows];
    let ghost key_types = seq![customer_sale_types()];
    proof {
        assert(read_columns(columns@) =~= address_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= types@);
        assert(key_columns@ =~= seq![0usize]);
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
        sends_exactly(joined, sales_on_days(sale_rows, day_rows), sale_types()),
{
    let types = create_sale_types();
    let types_of_days = create_day_key_types();
    let (keys, keys_of_days) = (vec![2], vec![0]);
    let (kept, kept_of_days) = (vec![0, 1], vec![0]);
    proof {
        assert(equal_columns(keys@, 3, keys_of_days@) =~= is_day_of_sale());
        assert(joined_columns(kept@, 3, kept_of_days@) =~= sale_and_day());
        assert(pick_columns(types@, kept@) + pick_columns(types_of_days@, kept_of_days@)
            =~= sale_types());
    }
    join_on_equal_columns(
        sales,
        days,
        (&types, &types_of_days),
        (keys, keys_of_days),
        (kept, kept_of_days),
    )
}

/// The sales to the customers. The plan has the customers first: they are the side that is
/// kept in memory.
fn join_customers_with_sales(
    customers: RecordBatchOperatorSpec,
    sales: RecordBatchOperatorSpec,
    Ghost(customer_rows): Ghost<Rows>,
    Ghost(sale_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        customers.worker_count() == sales.worker_count(),
        sends_exactly(customers, customer_rows, customer_types()),
        sends_exactly(sales, sale_rows, sale_types()),
    ensures
        joined.worker_count() == sales.worker_count(),
        sends_exactly(joined, sales_to_customers(customer_rows, sale_rows), customer_sale_types()),
{
    let types = create_customer_types();
    let types_of_sales = create_sale_types();
    let (keys, keys_of_sales) = (vec![0], vec![0]);
    let (kept, kept_of_sales) = (vec![1], vec![1]);
    proof {
        assert(equal_columns(keys@, 2, keys_of_sales@) =~= is_sale_to_customer());
        assert(joined_columns(kept@, 2, kept_of_sales@) =~= address_and_price());
        assert(pick_columns(types@, kept@) + pick_columns(types_of_sales@, kept_of_sales@)
            =~= customer_sale_types());
    }
    join_keeping_first(
        customers,
        sales,
        (&types, &types_of_sales),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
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
        sends_exactly(sales, sale_rows, customer_sale_types()),
    ensures
        joined.worker_count() == sales.worker_count(),
        sends_exactly(joined, sales_to_addresses(address_rows, sale_rows), address_sale_types()),
{
    let types = create_marked_address_types();
    let types_of_sales = create_customer_sale_types();
    let (keys, keys_of_sales) = (vec![0], vec![0]);
    let (kept, kept_of_sales) = (vec![1, 2, 3], vec![1]);
    proof {
        assert(equal_columns(keys@, 4, keys_of_sales@) =~= is_sale_to_address());
        assert(joined_columns(kept@, 4, kept_of_sales@) =~= zip_state_mark_and_price());
        assert(pick_columns(types@, kept@) + pick_columns(types_of_sales@, kept_of_sales@)
            =~= address_sale_types());
    }
    join_keeping_first(
        addresses,
        sales,
        (&types, &types_of_sales),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    )
}

/// The zips and the prices of the sales to the addresses: the join of the plan with these two
/// columns only. The addresses are the side that is kept in memory.
fn join_addresses_with_prices(
    addresses: RecordBatchOperatorSpec,
    sales: RecordBatchOperatorSpec,
    Ghost(address_rows): Ghost<Rows>,
    Ghost(sale_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        addresses.worker_count() == sales.worker_count(),
        sends_exactly(addresses, address_rows, marked_address_types()),
        sends_exactly(sales, sale_rows, customer_sale_types()),
    ensures
        joined.worker_count() == sales.worker_count(),
        sends_exactly(joined, prices_to_addresses(address_rows, sale_rows), zip_and_price_types()),
{
    let types = create_marked_address_types();
    let types_of_sales = create_customer_sale_types();
    let (keys, keys_of_sales) = (vec![0], vec![0]);
    let (kept, kept_of_sales) = (vec![1], vec![1]);
    proof {
        assert(equal_columns(keys@, 4, keys_of_sales@) =~= is_sale_to_address());
        assert(joined_columns(kept@, 4, kept_of_sales@) =~= zip_and_price_of_pair());
        assert(pick_columns(types@, kept@) + pick_columns(types_of_sales@, kept_of_sales@)
            =~= zip_and_price_types());
    }
    join_keeping_first(
        addresses,
        sales,
        (&types, &types_of_sales),
        (keys, keys_of_sales),
        (kept, kept_of_sales),
    )
}

/// The first part: the zips and the prices of the counted sales to listed addresses. Each of
/// these sales is counted, so the join keeps only the zip and the price, and the filter of the
/// plan is not run. The listed addresses are read twice,
/// by the scan of the customers and by the last join, and so are the customers at them, by the
/// scan of the sales and by the join with the sales.
fn find_sales_to_listed(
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
        have_values(all),
        are_values_of_query(constants.rows()[0]),
        days_with_keys.worker_count() == worker_count(*dispatcher),
        days_of_sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(days_with_keys, all.days, day_key_types()),
        sends_exactly(days_of_sales, all.days, day_key_types()),
    ensures
        result matches Ok(sales) ==> {
            &&& sales.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                sales,
                project(
                    filter(
                        rows_of_listed(all, constants.rows()[0]).sales_to_addresses(),
                        is_counted(constants.rows()[0]),
                    ),
                    zip_and_price(),
                ),
                zip_and_price_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let ghost kept = rows_of_listed(all, given);
    let ghost plain = addresses_of_plan(rows_of_tables(tables@));
    let ghost all_with_starts = project(plain, address_and_start_of_zip(functions[0]));
    let ghost starts = in_reverse(starts_of_query(given));
    let texts = read_listed_starts(constants)?;
    let compared_texts = read_listed_starts(constants)?;
    let is_listed_start = compare_with_listed_texts(
        3,
        compared_texts,
        Ghost(starts_of_query(given)),
    );
    let either = vec![is_listed_start, read_listed_states(constants, 2)?];
    assert(expression_views(either@) =~= seq![is_one_of(3, starts), is_listed_state(2, given)]);
    let can_be = vec![or(either)];
    let listed = vec![read_listed(constants, 3, 2)?];
    proof {
        assert(expression_views(can_be@) =~= can_be_listed(starts, given));
        assert(expression_views(listed@) =~= is_listed_address(given));
    }

    // The listed addresses. The mark is only made for the addresses that can be listed: those
    // with a start of the zip or a state that the query lists.
    let all_addresses = scan_addresses(dispatcher, tables);
    let with_starts = add_starts_of_zips(all_addresses, &functions[0], Ghost(plain));
    let types_with_start = create_address_with_start_types();
    let candidates = keep_rows(with_starts, can_be, &types_with_start);
    let ghost candidate_rows = filter(all_with_starts, can_be_listed(starts, given));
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
    assert(sends_exactly(listed_addresses, kept.addresses, marked_address_types()));
    let (mut address_readers, shared_addresses) = share_rows(listed_addresses, 2);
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

    // The sales of the quarter to one of these customers, and the joins of the plan.
    let sales = select_sales_to_customers(
        dispatcher,
        tables,
        customers_with_keys,
        days_with_keys,
        Ghost(kept.customers),
        Ghost(all.days),
    );
    assert(sends_exactly(sales, kept.sales, sale_types()));
    let on_days = join_sales_with_days(sales, days_of_sales, Ghost(kept.sales), Ghost(all.days));
    let to_customers = join_customers_with_sales(
        customers_of_sales,
        on_days,
        Ghost(kept.customers),
        Ghost(sales_on_days(kept.sales, all.days)),
    );
    let prices = join_addresses_with_prices(
        addresses_of_sales,
        to_customers,
        Ghost(kept.addresses),
        Ghost(kept.sales_to_customers()),
    );
    proof {
        sales_to_listed_are_all_counted(all, given);
        prices_are_of_sales_to_addresses(kept.addresses, kept.sales_to_customers());
    }
    assert(sends_exactly(
        prices,
        project(filter(kept.sales_to_addresses(), is_counted(given)), zip_and_price()),
        zip_and_price_types(),
    ));

    // The customers read the addresses, so the addresses come after them.
    let with_customers = run_with_source(shared_customers, prices);
    Ok(run_with_source(shared_addresses, with_customers))
}

/// The second part: the counted sales that are not to a listed address. The sales with a high
/// price are read twice, by the scan of the customers and by the join with them, and so are
/// these sales with the addresses of their customers, by the scan of the addresses and by the
/// last join.
fn find_high_priced_elsewhere(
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
        result matches Ok(sales) ==> {
            &&& sales.worker_count() == worker_count(*dispatcher)
            &&& sends_exactly(
                sales,
                filter(
                    rows_of_high_priced(
                        addresses_of_plan(rows_of_tables(tables@)),
                        all,
                        constants.rows()[0],
                        functions[0],
                    ).sales_to_addresses(),
                    is_counted_elsewhere(constants.rows()[0]),
                ),
                address_sale_types(),
            )
        },
{
    let ghost given = constants.rows()[0];
    let ghost plain = addresses_of_plan(rows_of_tables(tables@));
    let ghost kept = rows_of_high_priced(plain, all, given, functions[0]);
    let texts = read_listed_starts(constants)?;
    let high = vec![read_high_price(constants, 1)?];
    let listed = vec![read_listed(constants, 2, 1)?];
    let no = vec![constant(ExecValue::Boolean(false))];
    proof {
        assert(expression_views(high@) =~= is_high_priced_sale(given));
        assert(expression_views(listed@) =~= seq![is_listed(2, 1, given)]);
        assert(expression_views(no@) =~= seq![Expression::Constant(Value::Boolean(false))]);
    }
    let not_listed = case(listed, no, constant(ExecValue::Boolean(true)));
    assert(not_listed@ == is_not_to_listed(given));
    let counted = vec![not_listed, read_counted(constants)?];
    assert(expression_views(counted@) =~= is_counted_elsewhere(given));

    // The sales of the quarter with a high price.
    let of_quarter = select_sales_on_days(dispatcher, tables, days_with_keys, Ghost(all.days));
    let types_of_sales = create_sale_types();
    let sales = keep_rows(of_quarter, high, &types_of_sales);
    assert(sends_exactly(sales, kept.sales, sale_types()));
    let on_days = join_sales_with_days(sales, days_of_sales, Ghost(kept.sales), Ghost(all.days));
    let ghost day_rows = high_priced_on_days(all, given);
    let (mut sale_readers, shared_sales) = share_rows(on_days, 2);
    let ghost all_sale_readers = sale_readers@;
    let sales_of_customers = sale_readers.pop().unwrap();
    let sales_with_customers = sale_readers.pop().unwrap();
    proof {
        assert(sales_of_customers == all_sale_readers[1]);
        assert(sales_with_customers == all_sale_readers[0]);
        assert(sends_exactly(sales_of_customers, day_rows, sale_types()));
        assert(sends_exactly(sales_with_customers, day_rows, sale_types()));
    }

    // Their customers.
    let customers = select_customers_with_keys(
        dispatcher,
        tables,
        sales_with_customers,
        0,
        Ghost(day_rows),
        Ghost(sale_types()),
    );
    assert(sends_exactly(customers, kept.customers, customer_types()));
    let to_customers = join_customers_with_sales(
        customers,
        sales_of_customers,
        Ghost(kept.customers),
        Ghost(day_rows),
    );
    let ghost customer_rows = high_priced_to_customers(all, given);
    let (mut customer_readers, shared_customers) = share_rows(to_customers, 2);
    let ghost all_customer_readers = customer_readers@;
    let sales_of_addresses = customer_readers.pop().unwrap();
    let sales_with_addresses = customer_readers.pop().unwrap();
    proof {
        assert(sales_of_addresses == all_customer_readers[1]);
        assert(sales_with_addresses == all_customer_readers[0]);
        assert(sends_exactly(sales_of_addresses, customer_rows, customer_sale_types()));
        assert(sends_exactly(sales_with_addresses, customer_rows, customer_sale_types()));
    }

    // The addresses of these customers, with their marks, and the last join of the plan.
    let addresses = select_addresses_of_sales(
        dispatcher,
        tables,
        sales_with_addresses,
        Ghost(customer_rows),
    );
    let ghost address_rows = addresses_of_high_priced(plain, all, given);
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
    assert(kept.sales_to_customers() == customer_rows);
    assert(sends_exactly(to_addresses, kept.sales_to_addresses(), address_sale_types()));
    let joined_types = create_address_sale_types();
    let counted_sales = keep_rows(to_addresses, counted, &joined_types);

    // The sales with the addresses of their customers read the sales, so those come after them.
    let with_customers = run_with_source(shared_customers, counted_sales);
    Ok(run_with_source(shared_sales, with_customers))
}

/// The sum of the prices of the counted sales for each zip, and the first of the zips, as many
/// as the query asks for.
fn sum_prices_by_zip(
    prices: RecordBatchOperatorSpec,
    constants: &RecordBatch,
    Ghost(rows): Ghost<Rows>,
) -> (first: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constants(constants.rows()[0]),
        accepts_constant_types(constants.column_types()),
        sends_exactly(prices, project(rows, zip_and_price()), zip_and_price_types()),
    ensures
        first.worker_count() == prices.worker_count(),
        sends_in_order(first, first_sums_by_zip(rows, constants.rows()[0]), answer_types()),
{
    let ghost given = constants.rows()[0];
    let row_count = read_count_constant(constants, 15);
    let offset = read_count_constant(constants, 16);
    let types = create_zip_and_price_types();
    let keys = vec![0];
    let sums = vec![GroupFunction::Sum(1)];
    proof {
        assert(read_columns(keys@) =~= zip_only());
        assert(group_functions(sums@, types@) =~= seq![sum_of_prices()]);
        assert(group_types(types@, keys@, sums@) =~= answer_types());
    }
    let groups = group_rows(prices, keys, sums, &types);
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= zip_and_sum());
        assert(pick_columns(answer_types(), columns@) =~= answer_types());
    }
    let sums_of_zips = pick_columns_of(groups, columns, Ghost(answer_types()));
    assert(sends_exactly(sums_of_zips, sums_by_zip(rows), answer_types()));
    let order = vec![OrderBy::new(0, false, true)];
    assert(sort_keys(order@) =~= by_zip());
    sort_and_limit_rows(sums_of_zips, order, row_count, offset, Ghost(answer_types()))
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
            rows_of_tables(tables@)[0].count(row) > 0 ==> accepts_row(0, row),
        forall|row: Row| #[trigger]
            rows_of_tables(tables@)[2].count(row) > 0 ==> accepts_row(2, row),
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
    let ghost listed_rows = filter(
        rows_of_listed(all, given).sales_to_addresses(),
        is_counted(given),
    );
    let ghost other_rows = filter(
        rows_of_high_priced(plain, all, given, functions[0]).sales_to_addresses(),
        is_counted_elsewhere(given),
    );
    proof {
        rows_of_plan_have_values(all_tables, given, functions@);
        assert(are_values_of_query(given)) by {
            assert(is_null_or::<Decimal>(given, 11) && has_scale(given, 11, 2));
            assert(is_null_or::<&[u8]>(given, 12));
            assert(is_null_or::<&[u8]>(given, 13));
            assert(is_null_or::<&[u8]>(given, 14));
        }
        counted_sales_are_in_two_parts(plain, all, given, functions[0]);
    }

    // The days of the quarter have four readers: in each part, the scan of the sales, which has
    // to know their keys, and the join of the sales with them.
    let days = find_days_of_quarter(dispatcher, constants, tables);
    let (mut day_readers, shared_days) = share_rows(days, 4);
    let ghost all_day_readers = day_readers@;
    let days_of_high_priced = day_readers.pop().unwrap();
    let days_with_keys_of_high_priced = day_readers.pop().unwrap();
    let days_of_listed = day_readers.pop().unwrap();
    let days_with_keys_of_listed = day_readers.pop().unwrap();
    proof {
        assert(days_of_high_priced == all_day_readers[3]);
        assert(days_with_keys_of_high_priced == all_day_readers[2]);
        assert(days_of_listed == all_day_readers[1]);
        assert(days_with_keys_of_listed == all_day_readers[0]);
        assert(sends_exactly(days_of_high_priced, all.days, day_key_types()));
        assert(sends_exactly(days_with_keys_of_high_priced, all.days, day_key_types()));
        assert(sends_exactly(days_of_listed, all.days, day_key_types()));
        assert(sends_exactly(days_with_keys_of_listed, all.days, day_key_types()));
    }

    let to_listed = find_sales_to_listed(
        dispatcher,
        constants,
        tables,
        functions,
        days_with_keys_of_listed,
        days_of_listed,
        Ghost(all),
    )?;
    let elsewhere = find_high_priced_elsewhere(
        dispatcher,
        constants,
        tables,
        functions,
        days_with_keys_of_high_priced,
        days_of_high_priced,
        Ghost(all),
    )?;
    let columns = vec![0, 3];
    proof {
        assert(sends_exactly(to_listed, project(listed_rows, zip_and_price()), zip_and_price_types()));
        assert(sends_exactly(elsewhere, other_rows, address_sale_types()));
        assert(read_columns(columns@) =~= zip_and_price());
        assert(pick_columns(address_sale_types(), columns@) =~= zip_and_price_types());
    }
    let prices_elsewhere = pick_columns_of(elsewhere, columns, Ghost(address_sale_types()));
    let types = create_zip_and_price_types();
    let prices = unite_rows(to_listed, prices_elsewhere, &types);
    let ghost counted_rows = filter(all.sales_to_addresses(), is_counted(given));
    proof {
        project_both(listed_rows, other_rows, zip_and_price());
    }
    assert(sends_exactly(prices, project(counted_rows, zip_and_price()), zip_and_price_types()));
    let first = sum_prices_by_zip(prices, constants, Ghost(counted_rows));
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
        assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
        each_row_is_in_a_row_group(tables[0].rows_by_row_group(), |row: Row| accepts_row(0, row));
        each_row_is_in_a_row_group(tables[2].rows_by_row_group(), |row: Row| accepts_row(2, row));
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
