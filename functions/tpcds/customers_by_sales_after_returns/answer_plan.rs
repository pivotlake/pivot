//! The chain that runs in place of the plan: every step of the plan, one after the other. The
//! reasons with the description are found first, the scan of the returns only decodes the
//! returns for them, and the scan of the sales only decodes the sales of the tickets of those
//! returns.

mod kit_bound;
mod kit_compute;
mod kit_distinct_keys;
mod kit_expression;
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

use self::kit_compute::compute_rows;
use self::kit_expression::{
    ExecExpression, arithmetic, case, cast, column, compare, constant, expression_views, is_null,
    not, text,
};
use self::kit_filter::keep_rows;
use self::kit_group::{GroupFunction, group_functions, group_rows, group_types};
use self::kit_join::{
    equal_columns, join_on_equal_columns, joined_columns, keys_are_compared, one_key_matches,
    two_keys_match, values_match,
};
use self::kit_join_order::projected_rows_have_all_columns;
use self::kit_lost_rows::{join_misses_no_row, sends_all_but};
use self::kit_order::{sort_and_limit_rows, sort_keys};
use self::kit_pick::pick_columns_of;
use self::kit_rows::{return_in_order, sends_exactly, sends_in_order};
use self::kit_scalar::{ExecNumberType, int32_numbers};
use self::kit_scan::scan_rows;
use self::kit_share::{run_with_source, share_rows};
use self::kit_value::{ExecValue, read_count_constant};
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
use sql_semantics::pipeline::column_value::value_or_null;
use sql_semantics::pipeline::shared_batches::SharedBatches;
use sql_semantics::query::{is_an_answer, rows_of_tables, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::operator::{filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{limit, sort};
use sql_semantics::sql::value::{Row, Rows};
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

/// The sales with a wanted return, once for each such return. The wanted returns are read
/// once, by a chain that the plan has to be run with.
fn find_returned_sales(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
) -> (result: (RecordBatchOperatorSpec, SharedBatches))
    requires
        constants.rows().len() == 1,
        accepts_constant_types(constants.column_types()),
        tables.len() == 3,
        accepts_table_types(0, tables[0].column_types()),
        accepts_table_types(1, tables[1].column_types()),
        accepts_table_types(2, tables[2].column_types()),
    ensures
        result.0.worker_count() == worker_count(*dispatcher),
        result.1.source().worker_count() == worker_count(*dispatcher),
        sends_exactly(
            result.0,
            returned_sales(rows_of_tables(tables@), constants.rows()[0]),
            returned_sale_types(),
        ),
{
    let ghost all_tables = rows_of_tables(tables@);
    let ghost given = constants.rows()[0];
    assert(all_tables[0] == table_rows(tables[0].rows_by_row_group()));

    // The wanted returns have two readers: the scan of the sales, which has to know their
    // tickets, and the join of the sales with them.
    let return_types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32];
    assert(return_types@ =~= self::return_types());
    let ghost return_rows = wanted_returns(all_tables, given);
    let all_returns = find_wanted_returns(dispatcher, constants, tables);
    let (mut readers, shared_returns) = share_rows(all_returns, 2);
    let ghost both_readers = readers@;
    let returns_with_keys = readers.pop().unwrap();
    let returns = readers.pop().unwrap();
    assert(returns_with_keys == both_readers[1] && returns == both_readers[0]);
    assert(sends_exactly(returns, return_rows, self::return_types()));
    assert(sends_exactly(returns_with_keys, return_rows, self::return_types()));

    // The sales of the tickets of the wanted returns.
    let columns = vec![2, 9, 3, 10, 13];
    let sale_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    proof {
        assert(read_columns(columns@) =~= sale_columns());
        assert(pick_columns(tables[0].column_types(), columns@) =~= sale_types@);
    }
    let key_chains = vec![returns_with_keys];
    let key_columns = vec![1];
    let filter_columns = vec![1];
    let ghost key_rows = seq![return_rows];
    let ghost key_types = seq![return_types@];
    let sales = select_rows_with_keys(
        dispatcher,
        &tables[0],
        columns,
        &sale_types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let ghost sale_rows = project(all_tables[0], sale_columns());
    let ghost is_lost = has_key_of_no_row(key_rows, seq![1usize], seq![1usize]);
    assert(sends_all_but(sales, sale_rows, is_lost, sale_types@));

    // Each of them with the wanted returns of its item and ticket.
    let (keys, keys_of_returns) = (vec![0, 1], vec![0, 1]);
    let (kept, kept_of_returns) = (vec![2, 3, 4], vec![2]);
    let joined_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    proof {
        assert(equal_columns(keys@, 5, keys_of_returns@) =~= is_returned_sale());
        assert(joined_columns(kept@, 5, kept_of_returns@) =~= customer_and_quantities());
        assert(pick_columns(sale_types@, kept@) + pick_columns(return_types@, kept_of_returns@)
            =~= joined_types@);
    }
    let joined = join_on_equal_columns(
        sales,
        returns,
        (&sale_types, &return_types),
        (keys, keys_of_returns),
        (kept, kept_of_returns),
    );
    proof {
        projected_rows_have_all_columns(all_tables[0], sale_columns());
        projected_rows_have_all_columns(
            filter(
                product(
                    project(all_tables[1], return_columns()),
                    reasons_asked_for(all_tables, given),
                ),
                has_reason(),
            ),
            return_and_reason(),
        );
        assert forall|row: Row, other: Row|
            #![trigger sale_rows.count(row), return_rows.count(other)]
            sale_rows.count(row) > 0 && is_lost(row) && return_rows.count(other)
                > 0 implies !passes_all(is_returned_sale(), row + other) by {
            keys_are_compared(row, other, seq![0usize, 1], seq![0usize, 1]);
            two_keys_match(row, (0, 1), other, (0, 1));
            assert(equal_columns(seq![0usize, 1], 5, seq![0usize, 1]) =~= is_returned_sale());
            if values_match(row[1], other[1]) {
                equal_values_have_a_key(return_rows, 1, other, row[1]);
                assert(key_rows[0] == return_rows);
            }
        }
        join_misses_no_row(
            joined,
            (sales, sale_rows, is_lost, sale_types@),
            (returns, return_rows, return_types@),
            is_returned_sale(),
            customer_and_quantities(),
            joined_types@,
        );
    }
    assert(joined_types@ =~= returned_sale_types());
    (joined, shared_returns)
}

/// The sum of the returned sales of each customer.
fn sum_sales_of_customers(
    joined: RecordBatchOperatorSpec,
    Ghost(all_tables): Ghost<Seq<Rows>>,
    Ghost(given): Ghost<Row>,
) -> (customers: RecordBatchOperatorSpec)
    requires
        sends_exactly(joined, returned_sales(all_tables, given), returned_sale_types()),
    ensures
        customers.worker_count() == joined.worker_count(),
        sends_exactly(customers, sums_of_customers(all_tables, given), sum_types()),
{
    let joined_types = vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
    ];
    assert(joined_types@ =~= returned_sale_types());
    // What each of these sales comes to after the return.
    let quantities = ExecNumberType::Decimal { precision: 17, scale: 0 };
    let amounts = ExecNumberType::Decimal { precision: 17, scale: 2 };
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
        cast(column(2), amounts),
        amounts,
    );
    assert(after_return@ == price_of_quantity(quantity_kept()));
    let without_return = arithmetic(
        cast(column(1), quantities),
        ArithmeticOperator::Multiply,
        cast(column(2), amounts),
        amounts,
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
    // The kit writes every decimal with room for 38 digits.
    let amount_types = vec![Type::Int32, Type::Decimal { precision: 38, scale: 2 }];
    let sales_of_customers = compute_rows(joined, outputs, &joined_types, &amount_types);
    let ghost amount_rows = sales_after_returns(all_tables, given);
    assert(sends_exactly(sales_of_customers, amount_rows, amount_types@));

    // The sum of each customer.
    let keys = vec![0];
    let sums = vec![GroupFunction::Sum(1)];
    let ghost sum_types = sum_types();
    proof {
        assert(read_columns(keys@) =~= key_only());
        assert(group_functions(sums@, amount_types@) =~= sum_of_sales());
        assert(group_types(amount_types@, keys@, sums@) =~= sum_types);
    }
    let groups = group_rows(sales_of_customers, keys, sums, &amount_types);
    let columns = vec![0, 1];
    proof {
        assert(read_columns(columns@) =~= customer_and_sum());
        assert(pick_columns(sum_types, columns@) =~= sum_types);
    }
    let customers = pick_columns_of(groups, columns, Ghost(sum_types));
    customers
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

    let (joined, shared_returns) = find_returned_sales(dispatcher, constants, tables);
    let customers = sum_sales_of_customers(joined, Ghost(all_tables), Ghost(given));
    let ghost customer_rows = sums_of_customers(all_tables, given);
    let ghost sum_types = sum_types();

    // The customers with the smallest sums.
    let order = vec![OrderBy::new(1, false, true), OrderBy::new(0, false, true)];
    assert(sort_keys(order@) =~= by_sum_and_customer());
    let sorted = sort_and_limit_rows(customers, order, row_count, offset, Ghost(sum_types));
    let ghost answers = limit(sort(customer_rows, by_sum_and_customer()), given[1], given[2]);
    assert(sends_in_order(sorted, answers, sum_types));
    // The whole plan runs with the returns that its two readers take their rows from.
    let whole = run_with_source(shared_returns, sorted);
    return_in_order(whole, Ghost(answers), Ghost(sum_types))
}

} // verus!
