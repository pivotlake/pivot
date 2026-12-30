//! The chain that runs in place of the plan. The reasons with the description are found first,
//! and the scan of the returns only decodes the returns for them.
//!
//! The plan is then run for the sales to the customers with the smallest keys. Its answer has
//! the customers with the smallest sums, and the smallest sum is the NULL of a customer without
//! a known amount. If enough of the first customers have no sum, no other customer is in the
//! answer (`first_customers.rs`). If too few have none, the plan is run for all customers, and
//! the scan of the sales then only decodes those of the tickets with such a return.

mod column_values;
mod customer_numbers;
mod customer_sums;
mod fallback_gate;
mod first_customers;
mod group_lost_rows;
mod kit_bound;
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
mod sales_of_first_customers;
mod wait_for_chain;

use self::column_values::{all_are_wide, all_have, projected_are_wide};
use self::customer_numbers::MOST_CUSTOMERS;
use self::customer_sums::{
    amounts_of, amounts_without_customer, first_returns, first_sales, has_amount_and_no_customer,
    is_number_or_null, is_within, sales_with_returns, sums_of,
};
use self::fallback_gate::{
    count_of, count_rows, create_gate, gate_for, let_through_gate, mark_types, rows_through_gate,
    with_mark,
};
use self::first_customers::{
    Bounds, four_columns, gate_of_run, has_no_sum, one_column, proof_of_enough,
    returns_to_read_again, rows_to_sort, sorted_rows_give_the_answer, sums_found, two_columns,
};
use self::kit_compute::compute_rows;
use self::kit_distinct_keys::scanned_numbers_are_numbers;
use self::kit_expression::{
    ExecExpression, arithmetic, case, cast, column, compare, constant, expression_views, is_null,
    not, text,
};
use self::kit_fail::fail_plan;
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{
    equal_columns, join_on_equal_columns, joined_columns, keys_are_compared, one_key_matches,
    two_keys_match, values_match,
};
use self::kit_join_order::projected_rows_have_all_columns;
use self::kit_lost_rows::{join_misses_no_row, more_rows_can_be_lost, sends_all_but};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::{ExecNumberType, int32_numbers};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_union::unite_rows;
use self::kit_value::{ExecValue, read_count_constant};
use self::page_key_chains::is_equal_to_a_key;
use self::page_select_for_plan::{
    equal_values_have_a_key, has_key_of_no_row, select_rows_with_keys,
};
use self::plan_parts::{
    by_sum_and_customer, customer_and_quantities, customer_and_sales, customer_and_sum,
    has_description, has_reason, is_returned_sale, key_and_description, key_only,
    price_of_quantity, quantity_kept, reasons_asked_for, return_and_reason, return_columns,
    returned_sales, sale_columns, sales_after_returns, smallest_sums, sum_of_sales,
    sums_of_customers, wanted_returns,
};
use self::sales_of_first_customers::{
    has_no_return, sale_positions, scan_first_sales,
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
use sql_semantics::pipeline::column_value::{is_null_or, value_or_null};
use sql_semantics::pipeline::shared_batches::SharedBatches;
use sql_semantics::query::{arrive_in_order, is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

/// The plan is the smallest sums of the customers.
proof fn plan_is_smallest_sums(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == smallest_sums(tables, constants),
{
}

/// The types of the item, the ticket and the returned quantity of a return, and of the key of
/// its reason.
pub open spec fn return_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Int32]
}

fn copy_bytes(bytes: &[u8]) -> (copy: Vec<u8>)
    ensures
        copy@ == bytes@,
{
    let mut copy = Vec::with_capacity(bytes.len());
    for i in 0..bytes.len()
        invariant
            copy@ == bytes@.take(i as int),
    {
        copy.push(bytes[i]);
        assert(bytes@.take(i + 1) =~= bytes@.take(i as int).push(bytes[i as int]));
    }
    assert(bytes@.take(bytes.len() as int) =~= bytes@);
    copy
}

/// The description that is asked for, which can be NULL.
fn read_description(constants: &RecordBatch) -> (description: ExecExpression)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
    ensures
        description@ == Expression::Constant(constants.rows()[0][0]),
{
    let descriptions = constants.read_column::<&[u8]>(0);
    assert(constants.rows()[0][0] == value_or_null(descriptions@[0]));
    match descriptions.read(0) {
        Some(bytes) => text(copy_bytes(bytes)),
        None => constant(ExecValue::Null),
    }
}

/// The returns for a reason with the description that is asked for.
fn find_wanted_returns(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (wanted: RecordBatchOperatorSpec)
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == 3,
        accepts_table_types(1, tables[1].column_types()),
        accepts_table_types(2, tables[2].column_types()),
    ensures
        wanted.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            wanted,
            wanted_returns(rows_of_tables(tables@), constants.rows()[0]),
            return_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    proof {
        assert(all_tables[1] == table_rows(tables[1].rows_by_row_group()));
        assert(all_tables[2] == table_rows(tables[2].rows_by_row_group()));
    }
    let columns = vec![0, 2];
    let types = vec![Type::Int32, Type::Utf8];
    proof {
        assert(read_columns(columns@) =~= key_and_description());
        assert(pick_columns(tables[2].column_types(), columns@) =~= types@);
    }
    let all_reasons = scan_rows(dispatcher, &tables[2], columns);
    let conditions = vec![compare(column(1), CompareType::Equal, read_description(constants))];
    assert(expression_views(conditions@) =~= has_description(given));
    let kept_reasons = keep_rows(all_reasons, conditions, &types);
    let columns = vec![0];
    let reason_types = vec![Type::Int32];
    proof {
        assert(read_columns(columns@) =~= key_only());
        assert(pick_columns(types@, columns@) =~= reason_types@);
    }
    let all_reasons = pick_columns_of(kept_reasons, columns, Ghost(types@));
    let ghost reason_rows = reasons_asked_for(all_tables, given);
    assert(sends_exactly(all_reasons, reason_rows, reason_types@));

    // The reasons have two readers: the scan of the returns, which has to know their keys, and
    // the join of the returns with them.
    let (mut readers, shared_reasons) = share_rows(all_reasons, 2);
    let ghost both_readers = readers@;
    let reasons_with_keys = readers.pop().unwrap();
    let reasons = readers.pop().unwrap();
    assert(reasons_with_keys == both_readers[1] && reasons == both_readers[0]);
    assert(sends_exactly(reasons, reason_rows, reason_types@));
    assert(sends_exactly(reasons_with_keys, reason_rows, reason_types@));

    // The returns for one of these reasons. A return has its reason in few different values,
    // so whether a reason is wanted is looked up once for each of them, and the other columns
    // are only read for the returns that are left: one in sixty or so.
    let columns = vec![2, 9, 8, 10];
    let types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    proof {
        assert(read_columns(columns@) =~= return_columns());
        assert(pick_columns(tables[1].column_types(), columns@) =~= types@);
    }
    let key_chains = vec![reasons_with_keys];
    let key_columns = vec![0];
    let filter_columns = vec![2];
    let ghost key_rows = seq![reason_rows];
    let ghost key_types = seq![reason_types@];
    let all_returns = select_rows_with_keys(
        dispatcher,
        &tables[1],
        columns,
        &types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let ghost return_rows = project(all_tables[1], return_columns());
    let ghost is_lost = has_key_of_no_row(key_rows, seq![0usize], seq![2usize]);
    assert(sends_all_but(all_returns, return_rows, is_lost, types@));
    let (keys, keys_of_reasons) = (vec![2], vec![0]);
    let (kept, kept_of_reasons) = (vec![0, 1, 3], vec![0]);
    proof {
        assert(equal_columns(keys@, 4, keys_of_reasons@) =~= has_reason());
        assert(joined_columns(kept@, 4, kept_of_reasons@) =~= return_and_reason());
        assert(pick_columns(types@, kept@) + pick_columns(reason_types@, kept_of_reasons@)
            =~= return_types());
    }
    let joined = join_on_equal_columns(
        all_returns,
        reasons,
        (&types, &reason_types),
        (keys, keys_of_reasons),
        (kept, kept_of_reasons),
    );
    proof {
        projected_rows_have_all_columns(all_tables[1], return_columns());
        projected_rows_have_all_columns(
            filter(project(all_tables[2], key_and_description()), has_description(given)),
            key_only(),
        );
        assert forall|row: Row, other: Row|
            #![trigger return_rows.count(row), reason_rows.count(other)]
            return_rows.count(row) > 0 && is_lost(row) && reason_rows.count(other)
                > 0 implies !passes_all(has_reason(), row + other) by {
            keys_are_compared(row, other, seq![2usize], seq![0usize]);
            one_key_matches(row, 2, other, 0);
            assert(equal_columns(seq![2usize], 4, seq![0usize]) =~= has_reason());
            if values_match(row[2], other[0]) {
                equal_values_have_a_key(reason_rows, 0, other, row[2]);
                assert(key_rows[0] == reason_rows);
            }
        }
        join_misses_no_row(
            joined,
            (all_returns, return_rows, is_lost, types@),
            (reasons, reason_rows, reason_types@),
            has_reason(),
            return_and_reason(),
            return_types(),
        );
    }
    run_with_source(shared_reasons, joined)
}

/// The types of the customer, the quantity and the price of a sale, and of the quantity that
/// was returned.
pub open spec fn returned_sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32]
}

/// The types of a customer and a sum.
pub open spec fn sum_types() -> Seq<Type> {
    seq![Type::Int32, Type::Decimal { precision: 38, scale: 2 }]
}

/// The types of the item, the ticket, the customer, the quantity and the price of a sale.
pub open spec fn sale_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ]
}

fn create_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == sale_types(),
{
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    assert(types@ =~= sale_types());
    types
}

fn create_return_types() -> (types: Vec<Type>)
    ensures
        types@ == return_types(),
{
    let types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    assert(types@ =~= return_types());
    types
}

/// The types of a customer and an amount, or a sum. The kit writes every decimal with room for
/// 38 digits.
fn create_sum_types() -> (types: Vec<Type>)
    ensures
        types@ == sum_types(),
{
    let types = vec![Type::Int32, Type::Decimal { precision: 38, scale: 2 }];
    assert(types@ =~= sum_types());
    types
}

/// The sales with the returns of their item and ticket. The sales that `sales` leaves out have
/// a ticket without a return.
fn join_with_returns(
    sales: RecordBatchOperatorSpec,
    returned: RecordBatchOperatorSpec,
    Ghost(sale_rows): Ghost<Rows>,
    Ghost(return_rows): Ghost<Rows>,
) -> (joined: RecordBatchOperatorSpec)
    requires
        returned.worker_count() == sales.worker_count(),
        sends_all_but(sales, sale_rows, has_no_return(return_rows), sale_types()),
        sends_exactly(returned, return_rows, return_types()),
        all_are_wide(sale_rows, 5),
        all_are_wide(return_rows, 4),
    ensures
        joined.worker_count() == sales.worker_count(),
        sends_exactly(joined, sales_with_returns(sale_rows, return_rows), returned_sale_types()),
{
    let sale_types = create_sale_types();
    let return_types = create_return_types();
    let ghost is_lost = has_no_return(return_rows);
    let (keys, keys_of_returns) = (vec![0, 1], vec![0, 1]);
    let (kept, kept_of_returns) = (vec![2, 3, 4], vec![2]);
    proof {
        assert(equal_columns(keys@, 5, keys_of_returns@) =~= is_returned_sale());
        assert(joined_columns(kept@, 5, kept_of_returns@) =~= customer_and_quantities());
        assert(pick_columns(sale_types@, kept@) + pick_columns(return_types@, kept_of_returns@)
            =~= returned_sale_types());
    }
    let joined = join_on_equal_columns(
        sales,
        returned,
        (&sale_types, &return_types),
        (keys, keys_of_returns),
        (kept, kept_of_returns),
    );
    proof {
        assert forall|row: Row, other: Row|
            #![trigger sale_rows.count(row), return_rows.count(other)]
            sale_rows.count(row) > 0 && is_lost(row) && return_rows.count(other)
                > 0 implies !passes_all(is_returned_sale(), row + other) by {
            keys_are_compared(row, other, seq![0usize, 1], seq![0usize, 1]);
            two_keys_match(row, (0, 1), other, (0, 1));
            assert(equal_columns(seq![0usize, 1], 5, seq![0usize, 1]) =~= is_returned_sale());
            if values_match(row[1], other[1]) {
                equal_values_have_a_key(return_rows, 1, other, row[1]);
            }
        }
        join_misses_no_row(
            joined,
            (sales, sale_rows, is_lost, sale_types@),
            (returned, return_rows, return_types@),
            is_returned_sale(),
            customer_and_quantities(),
            returned_sale_types(),
        );
    }
    joined
}

/// What each returned sale comes to after the return, with its customer.
fn compute_amounts(
    joined: RecordBatchOperatorSpec,
    Ghost(joined_rows): Ghost<Rows>,
) -> (amounts: RecordBatchOperatorSpec)
    requires
        sends_exactly(joined, joined_rows, returned_sale_types()),
    ensures
        amounts.worker_count() == joined.worker_count(),
        sends_exactly(amounts, project(joined_rows, customer_and_sales()), sum_types()),
{
    let joined_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    assert(joined_types@ =~= returned_sale_types());
    let quantities = ExecNumberType::Decimal { precision: 17, scale: 0 };
    let decimals = ExecNumberType::Decimal { precision: 17, scale: 2 };
    let kept_quantity = arithmetic(
        column(1),
        ArithmeticOperator::Subtract,
        column(3),
        int32_numbers(),
    );
    assert(kept_quantity@ == quantity_kept());
    let after_return = arithmetic(
        cast(kept_quantity, quantities),
        ArithmeticOperator::Multiply,
        cast(column(2), decimals),
        decimals,
    );
    assert(after_return@ == price_of_quantity(quantity_kept()));
    let without_return = arithmetic(
        cast(column(1), quantities),
        ArithmeticOperator::Multiply,
        cast(column(2), decimals),
        decimals,
    );
    assert(without_return@ == price_of_quantity(Expression::Column(1)));
    let conditions = vec![not(is_null(column(3)))];
    assert(expression_views(conditions@) =~= seq![
        Expression::Not(Box::new(Expression::IsNull(Box::new(Expression::Column(3))))),
    ]);
    let results = vec![after_return];
    assert(expression_views(results@) =~= seq![price_of_quantity(quantity_kept())]);
    let outputs = vec![column(0), case(conditions, results, without_return)];
    assert(expression_views(outputs@) =~= customer_and_sales());
    let amount_types = create_sum_types();
    compute_rows(joined, outputs, &joined_types, &amount_types)
}

/// The sum of the amounts of each customer.
fn sum_amounts(
    amounts: RecordBatchOperatorSpec,
    Ghost(amount_rows): Ghost<Rows>,
) -> (customers: RecordBatchOperatorSpec)
    requires
        sends_exactly(amounts, amount_rows, sum_types()),
    ensures
        customers.worker_count() == amounts.worker_count(),
        sends_exactly(
            customers,
            project(aggregate(amount_rows, key_only(), sum_of_sales()), customer_and_sum()),
            sum_types(),
        ),
{
    let amount_types = create_sum_types();
    let keys = vec![0];
    let sums = vec![GroupFunction::Sum(1)];
    let ghost sum_types = sum_types();
    proof {
        assert(read_columns(keys@) =~= key_only());
        assert(group_functions(sums@, amount_types@) =~= sum_of_sales());
        assert(group_types(amount_types@, keys@, sums@) =~= sum_types);
    }
    let groups = group_rows(amounts, keys, sums, &amount_types);
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= customer_and_sum());
        assert(pick_columns(sum_types, columns@) =~= sum_types);
    }
    pick_columns_of(groups, columns, Ghost(sum_types))
}

/// Whether this is the table of the sales.
spec fn is_table_of_sales(table: &ParquetTable) -> bool {
    accepts_table_types(0, table.column_types())
}

/// The sales as the plan reads them.
spec fn all_sales(table: &ParquetTable) -> Rows {
    project(table_rows(table.rows_by_row_group()), sale_columns())
}

/// The sales have five columns, and a number or NULL as their customer.
proof fn sales_have_customers(table: &ParquetTable)
    requires
        is_table_of_sales(table),
    ensures
        all_are_wide(all_sales(table), 5),
        all_have(all_sales(table), 2, is_number_or_null()),
        pick_columns(table.column_types(), sale_positions()) =~= sale_types(),
        has_readable_columns(table.column_types(), sale_positions()),
{
    projected_are_wide(table_rows(table.rows_by_row_group()), sale_columns());
    let positions = sale_positions();
    assert(read_columns(positions) =~= sale_columns());
    assert forall|row: Row| #[trigger] all_sales(table).count(row) > 0 implies 0 <= 2 < row.len()
        && is_number_or_null()(row[2]) by {
        scanned_numbers_are_numbers(table, positions, row);
        assert(table.column_types()[positions[2] as int] == Type::Int32);
        assert(is_null_or::<i32>(row, 2));
    }
}

/// Two readers of the returns: one for the keys of the scan of the sales, and one for the join.
fn share_returns(
    returned: RecordBatchOperatorSpec,
    Ghost(return_rows): Ghost<Rows>,
) -> (result: (RecordBatchOperatorSpec, RecordBatchOperatorSpec, SharedBatches))
    requires
        sends_exactly(returned, return_rows, return_types()),
    ensures
        result.0.worker_count() == returned.worker_count(),
        result.1.worker_count() == returned.worker_count(),
        sends_exactly(result.0, return_rows, return_types()),
        sends_exactly(result.1, return_rows, return_types()),
        result.2.source() == returned,
{
    let (mut readers, shared) = share_rows(returned, 2);
    let ghost both_readers = readers@;
    let with_keys = readers.pop().unwrap();
    let to_join = readers.pop().unwrap();
    assert(with_keys == both_readers[1] && to_join == both_readers[0]);
    (with_keys, to_join, shared)
}

/// What the sales of all customers come to after these returns.
fn find_amounts(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    returned: RecordBatchOperatorSpec,
    Ghost(return_rows): Ghost<Rows>,
) -> (amounts: RecordBatchOperatorSpec)
    requires
        is_table_of_sales(&**table),
        returned.worker_count() == worker_count(*dispatcher),
        sends_exactly(returned, return_rows, return_types()),
        all_are_wide(return_rows, 4),
    ensures
        amounts.worker_count() == worker_count(*dispatcher),
        sends_exactly(amounts, amounts_of(all_sales(&**table), return_rows), sum_types()),
{
    let ghost sale_rows = all_sales(&**table);
    let (returned_with_keys, returned_to_join, shared) = share_returns(
        returned,
        Ghost(return_rows),
    );
    let columns = vec![2, 9, 3, 10, 13];
    let types = create_sale_types();
    let key_chains = vec![returned_with_keys];
    let key_columns = vec![1];
    let filter_columns = vec![1];
    let ghost key_rows = seq![return_rows];
    let ghost key_types = seq![return_types()];
    proof {
        sales_have_customers(&**table);
        assert(columns@ =~= sale_positions());
        assert(read_columns(columns@) =~= sale_columns());
    }
    let sales = select_rows_with_keys(
        dispatcher,
        table,
        columns,
        &types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    proof {
        let is_lost = has_key_of_no_row(key_rows, seq![1usize], seq![1usize]);
        assert(sends_all_but(sales, sale_rows, is_lost, types@));
        assert forall|row: Row| #[trigger] is_lost(row) implies has_no_return(return_rows)(row) by {
            let f = choose|f: int|
                0 <= f < key_rows.len() && !is_equal_to_a_key(
                    row[seq![1usize][f] as int],
                    #[trigger] key_rows[f],
                    seq![1usize][f] as int,
                );
            assert(f == 0);
        }
        more_rows_can_be_lost(sales, sale_rows, is_lost, has_no_return(return_rows), types@);
    }
    let joined = join_with_returns(sales, returned_to_join, Ghost(sale_rows), Ghost(return_rows));
    let amounts = compute_amounts(joined, Ghost(sales_with_returns(sale_rows, return_rows)));
    run_with_source(shared, amounts)
}

/// What the sales of the customers with a key up to `bound` come to after these returns.
fn find_first_amounts(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    returned: RecordBatchOperatorSpec,
    Ghost(return_rows): Ghost<Rows>,
    bound: i32,
) -> (amounts: RecordBatchOperatorSpec)
    requires
        is_table_of_sales(&**table),
        returned.worker_count() == worker_count(*dispatcher),
        sends_exactly(returned, return_rows, return_types()),
        all_are_wide(return_rows, 4),
        0 <= bound <= MOST_CUSTOMERS,
    ensures
        amounts.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            amounts,
            amounts_of(first_sales(all_sales(&**table), bound as int), return_rows),
            sum_types(),
        ),
{
    let ghost sale_rows = first_sales(all_sales(&**table), bound as int);
    let (returned_with_keys, returned_to_join, shared) = share_returns(
        returned,
        Ghost(return_rows),
    );
    let types = create_sale_types();
    proof {
        sales_have_customers(&**table);
    }
    let (sales, _sent) = scan_first_sales(
        dispatcher,
        table,
        &types,
        returned_with_keys,
        Ghost(return_types()),
        Ghost(return_rows),
        bound,
    );
    proof {
        assert(sends_all_but(sales, sale_rows, has_no_return(return_rows), sale_types()));
        assert forall|row: Row| #[trigger] sale_rows.count(row) > 0 implies row.len() == 5 by {
            assert(all_sales(&**table).count(row) > 0);
        }
    }
    let joined = join_with_returns(sales, returned_to_join, Ghost(sale_rows), Ghost(return_rows));
    let amounts = compute_amounts(joined, Ghost(sales_with_returns(sale_rows, return_rows)));
    run_with_source(shared, amounts)
}

/// The amounts without a customer that come from the returns of the tickets up to
/// `last_ticket`.
fn find_amounts_without_customer(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    returned: RecordBatchOperatorSpec,
    Ghost(return_rows): Ghost<Rows>,
    last_ticket: i32,
) -> (amounts: RecordBatchOperatorSpec)
    requires
        is_table_of_sales(&**table),
        returned.worker_count() == worker_count(*dispatcher),
        sends_exactly(returned, return_rows, return_types()),
        all_are_wide(return_rows, 4),
    ensures
        amounts.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            amounts,
            amounts_without_customer(all_sales(&**table), return_rows, last_ticket as int),
            sum_types(),
        ),
{
    let types = create_return_types();
    let conditions = vec![
        compare(
            column(1),
            CompareType::LessEqual,
            constant(ExecValue::Integer(last_ticket as i128)),
        ),
    ];
    assert(expression_views(conditions@) =~= is_within(1, last_ticket as int));
    let first = keep_rows(returned, conditions, &types);
    let ghost first_rows = first_returns(return_rows, last_ticket as int);
    proof {
        assert forall|row: Row| #[trigger] first_rows.count(row) > 0 implies row.len() == 4 by {
            assert(return_rows.count(row) > 0);
        }
    }
    let amounts = find_amounts(dispatcher, table, first, Ghost(first_rows));
    let conditions = vec![is_null(column(0)), not(is_null(column(1)))];
    assert(expression_views(conditions@) =~= has_amount_and_no_customer());
    let types = create_sum_types();
    keep_rows(amounts, conditions, &types)
}

/// Two gates from one row for the first run being enough: the one that is open then, and the
/// two readers of the one that is open otherwise.
fn create_gates_of_runs(
    enough: RecordBatchOperatorSpec,
    Ghost(enough_rows): Ghost<Rows>,
) -> (result: (
    RecordBatchOperatorSpec,
    (RecordBatchOperatorSpec, RecordBatchOperatorSpec),
    (SharedBatches, SharedBatches),
))
    requires
        sends_exactly(enough, enough_rows, mark_types()),
    ensures
        result.0.worker_count() == enough.worker_count(),
        result.1.0.worker_count() == enough.worker_count(),
        result.1.1.worker_count() == enough.worker_count(),
        result.2.0.source().worker_count() == enough.worker_count(),
        result.2.1.source().worker_count() == enough.worker_count(),
        sends_exactly(result.0, gate_for(enough_rows, 1, true), mark_types()),
        sends_exactly(result.1.0, gate_for(enough_rows, 1, false), mark_types()),
        sends_exactly(result.1.1, gate_for(enough_rows, 1, false), mark_types()),
{
    let types = vec![Type::Int32];
    assert(types@ =~= mark_types());
    let counted = count_rows(enough, &types, Ghost(enough_rows));
    let (mut readers, shared_count) = share_rows(counted, 2);
    let ghost both_readers = readers@;
    let count_for_second = readers.pop().unwrap();
    let count_for_first = readers.pop().unwrap();
    assert(count_for_second == both_readers[1] && count_for_first == both_readers[0]);
    let gate_of_first = create_gate(count_for_first, 1, true, Ghost(count_of(enough_rows)));
    let gate_of_second = create_gate(count_for_second, 1, false, Ghost(count_of(enough_rows)));
    let ghost second_rows = gate_for(enough_rows, 1, false);
    assert(sends_exactly(gate_of_second, second_rows, mark_types()));
    let (mut readers, shared_gate) = share_rows(gate_of_second, 2);
    let ghost both_readers = readers@;
    let gate_of_sums = readers.pop().unwrap();
    let gate_of_returns = readers.pop().unwrap();
    assert(gate_of_sums == both_readers[1] && gate_of_returns == both_readers[0]);
    (gate_of_first, (gate_of_returns, gate_of_sums), (shared_count, shared_gate))
}

/// The sums that go through a gate.
fn let_sums_through(
    sums: RecordBatchOperatorSpec,
    gate: RecordBatchOperatorSpec,
    Ghost(sum_rows): Ghost<Rows>,
    Ghost(gate_rows): Ghost<Rows>,
) -> (passed: RecordBatchOperatorSpec)
    requires
        gate.worker_count() == sums.worker_count(),
        sends_exactly(sums, sum_rows, sum_types()),
        sends_exactly(gate, gate_rows, mark_types()),
    ensures
        passed.worker_count() == sums.worker_count(),
        sends_exactly(passed, rows_through_gate(sum_rows, two_columns(), gate_rows), sum_types()),
{
    let types = create_sum_types();
    let outputs = vec![column(0), column(1), constant(ExecValue::Integer(0))];
    let kept = vec![0, 1];
    proof {
        assert(!types@.contains(Type::Variant));
        assert(read_columns(kept@) =~= two_columns());
        assert(expression_views(outputs@) =~= with_mark(two_columns()));
    }
    let_through_gate(sums, gate, &types, outputs, kept, Ghost(sum_rows), Ghost(gate_rows))
}

/// One row if the first run is enough: if at least `least` of its sums are NULL, and there is
/// an amount without a customer.
fn check_first_run(
    sums: RecordBatchOperatorSpec,
    known_amounts: RecordBatchOperatorSpec,
    least: usize,
    Ghost(sum_rows): Ghost<Rows>,
    Ghost(known_rows): Ghost<Rows>,
) -> (enough: RecordBatchOperatorSpec)
    requires
        known_amounts.worker_count() == sums.worker_count(),
        sends_exactly(sums, sum_rows, sum_types()),
        sends_exactly(known_amounts, known_rows, sum_types()),
        least <= i64::MAX,
    ensures
        enough.worker_count() == sums.worker_count(),
        sends_exactly(
            enough,
            rows_through_gate(
                gate_for(filter(sum_rows, has_no_sum()), least as int, true),
                one_column(),
                gate_for(known_rows, 1, true),
            ),
            mark_types(),
        ),
{
    let types = create_sum_types();
    let conditions = vec![is_null(column(1))];
    assert(expression_views(conditions@) =~= has_no_sum());
    let without_sum = keep_rows(sums, conditions, &types);
    let ghost without_rows = filter(sum_rows, has_no_sum());
    let counted = count_rows(without_sum, &types, Ghost(without_rows));
    let many_without_sum = create_gate(counted, least, true, Ghost(count_of(without_rows)));
    let counted = count_rows(known_amounts, &types, Ghost(known_rows));
    let one_is_known = create_gate(counted, 1, true, Ghost(count_of(known_rows)));
    let mark_types = vec![Type::Int32];
    let outputs = vec![column(0), constant(ExecValue::Integer(0))];
    let kept = vec![0];
    proof {
        assert(mark_types@ =~= self::mark_types());
        assert(!mark_types@.contains(Type::Variant));
        assert(read_columns(kept@) =~= one_column());
        assert(expression_views(outputs@) =~= with_mark(one_column()));
    }
    let_through_gate(
        many_without_sum,
        one_is_known,
        &mark_types,
        outputs,
        kept,
        Ghost(gate_for(without_rows, least as int, true)),
        Ghost(gate_for(known_rows, 1, true)),
    )
}

/// The tickets up to this number are searched for an amount without a customer.
const LAST_TICKET: i32 = 100_000;

/// The customers up to this key are tried first. About one customer in 130 has no sum, so there
/// are nearly twice as many without one as the query returns.
fn pick_customer_bound(least: usize) -> (bound: i32)
    ensures
        0 <= bound <= MOST_CUSTOMERS,
{
    if least < 400 {
        250 * least as i32
    } else {
        MOST_CUSTOMERS
    }
}

/// The rows to sort: the sums of the first customers if they are enough, and else all sums.
fn find_sums_to_sort(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    returned: RecordBatchOperatorSpec,
    Ghost(return_rows): Ghost<Rows>,
    least: usize,
) -> (result: (RecordBatchOperatorSpec, Ghost<Bounds>))
    requires
        is_table_of_sales(&**table),
        returned.worker_count() == worker_count(*dispatcher),
        sends_exactly(returned, return_rows, return_types()),
        all_are_wide(return_rows, 4),
        least <= i64::MAX,
    ensures
        result.0.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            result.0,
            rows_to_sort(all_sales(&**table), return_rows, result.1@, least as int),
            sum_types(),
        ),
{
    let ghost sale_rows = all_sales(&**table);
    let bound = pick_customer_bound(least);
    let ghost bounds = Bounds { customer: bound as int, ticket: LAST_TICKET as int };

    // The returns have three readers: the first run, the search for an amount without a
    // customer, and the second run.
    let (mut readers, shared_returns) = share_rows(returned, 3);
    let ghost all_readers = readers@;
    let returned_again = readers.pop().unwrap();
    let returned_of_known = readers.pop().unwrap();
    let returned_of_first = readers.pop().unwrap();
    proof {
        assert(returned_again == all_readers[2] && returned_of_known == all_readers[1]
            && returned_of_first == all_readers[0]);
        assert(sends_exactly(returned_again, return_rows, return_types()));
        assert(sends_exactly(returned_of_known, return_rows, return_types()));
        assert(sends_exactly(returned_of_first, return_rows, return_types()));
    }

    // The first run, and whether it is enough.
    let first_amounts = find_first_amounts(
        dispatcher,
        table,
        returned_of_first,
        Ghost(return_rows),
        bound,
    );
    let ghost found_rows = sums_found(sale_rows, return_rows, bounds);
    let found = sum_amounts(
        first_amounts,
        Ghost(amounts_of(first_sales(sale_rows, bound as int), return_rows)),
    );
    assert(sends_exactly(found, found_rows, sum_types()));
    let (mut readers, shared_found) = share_rows(found, 2);
    let ghost both_readers = readers@;
    let found_to_pass = readers.pop().unwrap();
    let found_to_count = readers.pop().unwrap();
    assert(found_to_pass == both_readers[1] && found_to_count == both_readers[0]);
    let known_amounts = find_amounts_without_customer(
        dispatcher,
        table,
        returned_of_known,
        Ghost(return_rows),
        LAST_TICKET,
    );
    let enough = check_first_run(
        found_to_count,
        known_amounts,
        least,
        Ghost(found_rows),
        Ghost(amounts_without_customer(sale_rows, return_rows, LAST_TICKET as int)),
    );
    let ghost enough_rows = proof_of_enough(sale_rows, return_rows, bounds, least as int);
    assert(sends_exactly(enough, enough_rows, mark_types()));
    let (gate_of_first, (gate_of_returns, gate_of_sums), (shared_count, shared_gate)) =
        create_gates_of_runs(enough, Ghost(enough_rows));
    let ghost first_gate = gate_of_run(sale_rows, return_rows, bounds, least as int, true);
    let ghost second_gate = gate_of_run(sale_rows, return_rows, bounds, least as int, false);
    let passed = let_sums_through(
        found_to_pass,
        gate_of_first,
        Ghost(found_rows),
        Ghost(first_gate),
    );

    // The second run, which reads no sale if the first one is enough.
    let types = create_return_types();
    let outputs = vec![
        column(0),
        column(1),
        column(2),
        column(3),
        constant(ExecValue::Integer(0)),
    ];
    let kept = vec![0, 1, 2, 3];
    proof {
        assert(!types@.contains(Type::Variant));
        assert(read_columns(kept@) =~= four_columns());
        assert(expression_views(outputs@) =~= with_mark(four_columns()));
    }
    let again = let_through_gate(
        returned_again,
        gate_of_returns,
        &types,
        outputs,
        kept,
        Ghost(return_rows),
        Ghost(second_gate),
    );
    let ghost again_rows = returns_to_read_again(sale_rows, return_rows, bounds, least as int);
    proof {
        projected_are_wide(
            filter(
                product(project(return_rows, with_mark(four_columns())), second_gate),
                self::fallback_gate::has_mark_of_gate(4),
            ),
            four_columns(),
        );
    }
    let amounts_again = find_amounts(dispatcher, table, again, Ghost(again_rows));
    let sums_again = sum_amounts(amounts_again, Ghost(amounts_of(sale_rows, again_rows)));
    let passed_again = let_sums_through(
        sums_again,
        gate_of_sums,
        Ghost(sums_of(sale_rows, again_rows)),
        Ghost(second_gate),
    );

    // Both together: one of the two has no rows.
    let sum_types = create_sum_types();
    let both = unite_rows(passed, passed_again, &sum_types);
    let with_gate = run_with_source(shared_gate, both);
    let with_count = run_with_source(shared_count, with_gate);
    let with_found = run_with_source(shared_found, with_count);
    (run_with_source(shared_returns, with_found), Ghost(bounds))
}

/// The wanted returns have four columns.
proof fn wanted_returns_are_wide(tables: Seq<Rows>, constants: Row)
    ensures
        all_are_wide(wanted_returns(tables, constants), 4),
{
    projected_are_wide(
        filter(
            product(project(tables[1], return_columns()), reasons_asked_for(tables, constants)),
            has_reason(),
        ),
        return_and_reason(),
    );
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
        plan_is_smallest_sums(all_tables, given, functions@);
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table_types(1, tables[1].column_types()));
        assert(accepts_table_types(2, tables[2].column_types()));
        assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));
    }
    let row_count = read_count_constant(constants, 1);
    let offset = read_count_constant(constants, 2);
    if row_count > i64::MAX as usize || offset > i64::MAX as usize - row_count {
        return fail_plan(dispatcher, "the limit and the offset are too large together");
    }
    let ghost sale_rows = all_sales(&*tables[0]);
    let ghost return_rows = wanted_returns(all_tables, given);
    let ghost plan = plan_answers(all_tables, given, functions@);
    proof {
        sales_have_customers(&*tables[0]);
        wanted_returns_are_wide(all_tables, given);
        assert(sums_of(sale_rows, return_rows) == sums_of_customers(all_tables, given));
    }
    let returned = find_wanted_returns(dispatcher, constants, tables);
    let (sums, Ghost(bounds)) = find_sums_to_sort(
        dispatcher,
        &tables[0],
        returned,
        Ghost(return_rows),
        row_count + offset,
    );

    // The customers with the smallest sums.
    let order = vec![OrderBy::new(1, false, true), OrderBy::new(0, false, true)];
    assert(sort_keys(order@) =~= by_sum_and_customer());
    let sorted = sort_and_limit_rows(sums, order, row_count, offset, Ghost(sum_types()));
    let ghost found_answers = limit(
        sort(
            rows_to_sort(sale_rows, return_rows, bounds, row_count + offset),
            by_sum_and_customer(),
        ),
        Value::Integer(row_count as int),
        Value::Integer(offset as int),
    );
    assert(sends_in_order(sorted, found_answers, sum_types()));
    let answer = return_in_order(sorted, Ghost(found_answers), Ghost(sum_types()));
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(sent, plan) by {
            let output = choose|output: Seq<Row>| #[trigger]
                arrive_in_order(sent, output) && found_answers(output);
            sorted_rows_give_the_answer(
                sale_rows,
                return_rows,
                bounds,
                (row_count as int, offset as int),
                output,
            );
            assert(plan(output));
        }
    }
    answer
}

} // verus!
