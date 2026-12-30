//! The sales to the customers with a key up to a bound.
//!
//! The scan is given the keys from one to the bound, and with them the tickets that have a
//! return. A customer with a smaller key would come before all of these, so the sales to such
//! customers are read too, by a scan of their own. It leaves out every row group whose smallest
//! key is above zero, which is each of them where keys count from one. The number to compare
//! with is published by a worker (`customer_numbers.rs`), and the scan waits for that
//! (`wait_for_chain.rs`): with nothing to compare, it would read the whole table.

use super::column_values::all_have;
use super::customer_numbers::{MOST_CUSTOMERS, is_slot_of_one, numbers_up_to, send_numbers};
use super::customer_sums::{
    first_sales, is_number_or_null, is_up_to, is_within, numbers_within_bound,
};
use super::kit_expression::{column, compare, constant, expression_views};
use super::kit_filter::keep_rows;
use super::kit_lost_rows::{
    filter_loses_no_other_rows, has_all_but, is_never_lost, rows_never_lost_are_sent, sends_all_but,
};
use super::kit_rows::sends_exactly;
use super::kit_union::unite_rows;
use super::kit_value::ExecValue;
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{
    equal_values_have_a_key, has_key_of_no_row, rows_with_keys, select_rows_with_keys,
};
use super::plan_parts::{c, sale_columns};
use super::wait_for_chain::wait_for_chain;
use arrow_array::RecordBatch;
use dispatch::{BoundarySlot, DataFlowDispatcher, Projection, RecordBatchOperatorSpec};
use parquet_engine::{ParquetTable, RowGroupFilter, table_input_with_filter_and_eq_predicates};
use planner::catalog::DynamicScanPredicate;
use planner::types::Type;
use sql_semantics::facts::projected_rows::{
    fewer_rows_have_fewer_projected, project_both, projected_row_has_a_source,
};
use sql_semantics::facts::table_rows::passing_rows_are_read;
use sql_semantics::facts::whole_columns::{
    projection_reads_whole_columns, whole_columns_have_their_types,
};
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::pipeline::chain::{Chain, worker_count};
use sql_semantics::pipeline::slots::{ValueSlot, create_boundary_slot};
use sql_semantics::query::{rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::scan::predicate::conditions_of;
use sql_semantics::scan::row_group_filter::{
    LeavesOutRowGroups, can_rule_out, condition_with, name_comparison, rows_to_read,
};
use sql_semantics::sql::expression::{
    CompareType, Expression, compare as compare_values, evaluate,
};
use sql_semantics::sql::operator::{
    evaluate_each, filter, passes_all, project, read_columns, union_all,
};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether the key of the customer is below one.
pub open spec fn is_below_one() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(c(2)),
            compare_type: CompareType::Less,
            right: Box::new(Expression::Constant(Value::Integer(1))),
        },
    ]
}

/// The columns of a sale that are read.
pub open spec fn sale_positions() -> Seq<usize> {
    seq![2usize, 9, 3, 10, 13]
}

/// A sale in a row group that is left out is not to a customer with a key below one.
proof fn left_out_sales_are_not_below_one(
    table: &ParquetTable,
    filter: Option<RowGroupFilter>,
    predicate: DynamicScanPredicate,
)
    requires
        predicate.column_idx == 3,
        name_comparison(predicate.compare_type) is Less,
        forall|value: Value| #[trigger]
            predicate.slot.allows(value) ==> value == Value::Integer(1),
        filter matches Some(filter) ==> forall|row_group: int|
            0 <= row_group < table.rows_by_row_group().len() && #[trigger] filter.can_leave_out(
                table.row_group(row_group),
            ) ==> can_rule_out(predicate, table.rows_by_row_group()[row_group]),
    ensures
        ({
            let passes = |row: Row| passes_all(is_below_one(), evaluate_each(sale_columns(), row));
            &&& rows_to_read(table, filter).subset_of(table_rows(table.rows_by_row_group()))
            &&& table_rows(table.rows_by_row_group()).filter(passes).subset_of(
                rows_to_read(table, filter),
            )
        }),
{
    let passes = |row: Row| passes_all(is_below_one(), evaluate_each(sale_columns(), row));
    let row_groups = table.rows_by_row_group();
    if let Some(filter) = filter {
        assert forall|row_group: int, i: int|
            0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len()
                && filter.can_leave_out(table.row_group(row_group)) implies !passes(
            #[trigger] row_groups[row_group][i],
        ) by {
            let row = row_groups[row_group][i];
            let sale = evaluate_each(sale_columns(), row);
            let value = choose|value: Value|
                {
                    &&& value != Value::Null
                    &&& #[trigger] predicate.slot.allows(value)
                    &&& forall|i: int|
                        0 <= i < row_groups[row_group].len() ==> evaluate(
                            condition_with(predicate, value),
                            #[trigger] row_groups[row_group][i],
                        ) != Value::Boolean(true)
                };
            reveal_with_fuel(evaluate, 2);
            assert(value == Value::Integer(1));
            assert(sale[2] == row[3]);
            assert(evaluate(is_below_one()[0], sale) == evaluate(
                condition_with(predicate, value),
                row,
            ));
        }
    }
    passing_rows_are_read(table, filter, passes);
}

/// Of the sales that are read, those to customers with a key below one are all there are.
proof fn all_sales_below_one_are_kept(all: Rows, read: Rows)
    requires
        read.subset_of(all),
        all.filter(
            |row: Row| passes_all(is_below_one(), evaluate_each(sale_columns(), row)),
        ).subset_of(read),
    ensures
        filter(project(read, sale_columns()), is_below_one()) == filter(
            project(all, sale_columns()),
            is_below_one(),
        ),
{
    let passes = |row: Row| passes_all(is_below_one(), evaluate_each(sale_columns(), row));
    let others = all.sub(read);
    fewer_rows_have_fewer_projected(read, all, sale_columns());
    assert(all =~= read.add(others));
    project_both(read, others, sale_columns());
    let (kept, kept_of_all) = (
        filter(project(read, sale_columns()), is_below_one()),
        filter(project(all, sale_columns()), is_below_one()),
    );
    assert forall|sale: Row| kept.count(sale) == kept_of_all.count(sale) by {
        if passes_all(is_below_one(), sale) && project(others, sale_columns()).count(sale) > 0 {
            projected_row_has_a_source(others, sale_columns(), sale);
            let source = choose|source: Row| #[trigger]
                others.count(source) > 0 && evaluate_each(sale_columns(), source) == sale;
            assert(passes(source));
            assert(all.filter(passes).count(source) <= read.count(source));
            assert(false);
        }
    }
    assert(kept =~= kept_of_all);
}

/// The sales to customers with a key below one. The number one is published in `slot`.
fn scan_sales_below_one(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    types: &Vec<Type>,
    slot: Arc<BoundarySlot>,
) -> (sales: RecordBatchOperatorSpec)
    requires
        has_readable_columns(table.column_types(), sale_positions()),
        types@ == pick_columns(table.column_types(), sale_positions()),
        table.column_types()[3] == Type::Int32,
        is_slot_of_one(*slot),
    ensures
        sales.worker_count() == worker_count(*dispatcher),
        sends_exactly(
            sales,
            filter(
                project(table_rows(table.rows_by_row_group()), sale_columns()),
                is_below_one(),
            ),
            types@,
        ),
{
    let ghost all = table_rows(table.rows_by_row_group());
    assert(sale_positions()[2] < table.column_types().len());
    let predicates = vec![
        DynamicScanPredicate {
            column_idx: 3,
            compare_type: planner::expression::CompareType::Less,
            slot: slot.clone(),
        },
    ];
    let ghost given = predicates@;
    let row_group_filter = table.build_row_group_filter(predicates);
    let columns = vec![2, 9, 3, 10, 13];
    let projection = Projection { column_indices: columns, extracts: Vec::new() };
    let no_conditions = Arc::new(Vec::new());
    let ghost to_read = rows_to_read(&**table, row_group_filter);
    proof {
        assert(columns@ =~= sale_positions());
        assert(read_columns(sale_positions()) =~= sale_columns());
        left_out_sales_are_not_below_one(&**table, row_group_filter, given[0]);
        all_sales_below_one_are_kept(all, to_read);
        assert(filter(to_read, conditions_of(no_conditions@)) =~= to_read);
        projection_reads_whole_columns(&projection);
        whole_columns_have_their_types(sale_positions(), table.column_types());
    }
    let read = table_input_with_filter_and_eq_predicates(
        dispatcher,
        table,
        projection,
        false,
        row_group_filter,
        None,
        no_conditions,
    );
    let ghost scan = read;
    // The numbers up to zero are none, but the slot has its value when that chain has finished.
    let published = send_numbers(dispatcher, 0, &slot);
    let read = wait_for_chain(read, published);
    let ghost all_sales = project(all, sale_columns());
    let ghost is_lost = |sale: Row| !passes_all(is_below_one(), sale);
    proof {
        let needed = project(to_read, sale_columns());
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            read.can_send(sent, true) implies has_all_but(
            rows_of_workers(sent),
            all_sales,
            is_lost,
        ) by {
            let arrived = rows_of_workers(sent);
            let scanned = choose|scanned: Seq<Seq<RecordBatch>>| #[trigger]
                scan.can_send(scanned, true) && arrived == rows_of_workers(scanned);
            assert(needed.subset_of(arrived));
            assert forall|sale: Row| #![trigger all_sales.count(sale)] #![trigger is_lost(sale)]
                all_sales.count(sale) > arrived.count(sale) implies is_lost(sale) by {
                if passes_all(is_below_one(), sale) {
                    assert(filter(needed, is_below_one()).count(sale) == needed.count(sale));
                    assert(filter(all_sales, is_below_one()).count(sale) == all_sales.count(sale));
                    assert(needed.count(sale) <= arrived.count(sale));
                }
            }
        }
        assert(sends_all_but(read, all_sales, is_lost, types@));
    }
    let conditions = vec![
        compare(column(2), CompareType::Less, constant(ExecValue::Integer(1))),
    ];
    assert(expression_views(conditions@) =~= is_below_one());
    let kept = keep_rows(read, conditions, types);
    proof {
        let below = filter(all_sales, is_below_one());
        filter_loses_no_other_rows(kept, read, all_sales, is_below_one(), is_lost, types@);
        // A row that the filter keeps is not one that can be lost.
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            kept.can_send(sent, true) implies has_all_but(
            rows_of_workers(sent),
            below,
            is_never_lost(),
        ) by {
            let arrived = rows_of_workers(sent);
            assert(has_all_but(arrived, below, is_lost));
            assert forall|sale: Row|
                #![trigger below.count(sale)]
                #![trigger is_never_lost()(sale)]
                below.count(sale) > arrived.count(sale) implies is_never_lost()(sale) by {
                assert(is_lost(sale));
            }
        }
        assert(sends_all_but(kept, below, is_never_lost(), types@));
        rows_never_lost_are_sent(kept, filter(all_sales, is_below_one()), types@);
    }
    kept
}

/// True for a sale whose ticket has none of the returns.
pub open spec fn has_no_return(returned: Rows) -> spec_fn(Row) -> bool {
    |sale: Row| !is_equal_to_a_key(sale[1], returned, 1)
}

/// The rows that the two scans send.
spec fn sales_sent(sales: Rows, returned: Rows, bound: int) -> Rows {
    union_all(
        rows_with_keys(
            sales,
            seq![numbers_up_to(bound).to_multiset(), returned],
            seq![0usize, 1],
            seq![2usize, 1],
        ),
        filter(sales, is_below_one()),
    )
}

/// Whether the key of a customer is one of the numbers up to the bound.
proof fn numbers_have_the_keys(value: Value, bound: int)
    requires
        is_number_or_null()(value),
        0 <= bound,
    ensures
        is_equal_to_a_key(value, numbers_up_to(bound).to_multiset(), 0) == (is_up_to(bound)(value)
            && value->Integer_0 >= 1),
{
    let numbers = numbers_up_to(bound);
    if is_up_to(bound)(value) && value->Integer_0 >= 1 {
        let row = numbers[value->Integer_0 - 1];
        assert(row == seq![value]);
        assert(numbers.contains(row));
        assert(numbers.to_multiset().count(row) > 0);
        equal_values_have_a_key(numbers.to_multiset(), 0, row, value);
    }
    if is_equal_to_a_key(value, numbers.to_multiset(), 0) {
        let row = choose|row: Row| #[trigger]
            numbers.to_multiset().count(row) > 0 && super::page_key_chains::are_equal(
                row[0],
                value,
            );
        assert(numbers.contains(row));
        let i = numbers.index_of(row);
        assert(row == seq![Value::Integer(i + 1)]);
    }
}

/// Whether the key of a customer is below one.
proof fn sales_below_one_pass(sale: Row)
    requires
        is_number_or_null()(sale[2]),
    ensures
        passes_all(is_below_one(), sale) == (sale[2] is Integer && sale[2]->Integer_0 < 1),
{
    let condition = is_below_one()[0];
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(condition, sale) == compare_values(
        sale[2],
        CompareType::Less,
        Value::Integer(1),
    ));
    if passes_all(is_below_one(), sale) {
        assert(evaluate(condition, sale) == Value::Boolean(true));
    }
}

/// Whether the scan with keys leaves a sale out.
proof fn sale_lacks_a_key(sale: Row, returned: Rows, bound: int)
    requires
        0 <= bound,
        is_number_or_null()(sale[2]),
    ensures
        has_key_of_no_row(
            seq![numbers_up_to(bound).to_multiset(), returned],
            seq![0usize, 1],
            seq![2usize, 1],
        )(sale) == (!(is_up_to(bound)(sale[2]) && sale[2]->Integer_0 >= 1) || has_no_return(
            returned,
        )(sale)),
{
    let key_rows = seq![numbers_up_to(bound).to_multiset(), returned];
    let (key_columns, filter_columns) = (seq![0usize, 1], seq![2usize, 1]);
    numbers_have_the_keys(sale[2], bound);
    let lacks_customer = !is_equal_to_a_key(
        sale[filter_columns[0] as int],
        key_rows[0],
        key_columns[0] as int,
    );
    let lacks_ticket = !is_equal_to_a_key(
        sale[filter_columns[1] as int],
        key_rows[1],
        key_columns[1] as int,
    );
    if has_key_of_no_row(key_rows, key_columns, filter_columns)(sale) {
        let f = choose|f: int|
            0 <= f < key_rows.len() && !is_equal_to_a_key(
                sale[filter_columns[f] as int],
                #[trigger] key_rows[f],
                key_columns[f] as int,
            );
        assert(f == 0 || f == 1);
        assert(lacks_customer || lacks_ticket);
    }
}

/// The two scans send the sales to the first customers, but for some without a return.
proof fn first_sales_are_sent(sales: Rows, returned: Rows, bound: int)
    requires
        0 <= bound,
        all_have(sales, 2, is_number_or_null()),
    ensures
        has_all_but(
            sales_sent(sales, returned, bound),
            first_sales(sales, bound),
            has_no_return(returned),
        ),
{
    let key_rows = seq![numbers_up_to(bound).to_multiset(), returned];
    let lacks_key = has_key_of_no_row(key_rows, seq![0usize, 1], seq![2usize, 1]);
    let with_keys = rows_with_keys(sales, key_rows, seq![0usize, 1], seq![2usize, 1]);
    let below = filter(sales, is_below_one());
    let sent = sales_sent(sales, returned, bound);
    let first = first_sales(sales, bound);
    let is_lost = has_no_return(returned);
    assert forall|sale: Row| #![trigger first.count(sale)] #![trigger is_lost(sale)]
        sent.count(sale) <= first.count(sale) && (first.count(sale) > sent.count(sale) ==> is_lost(
        sale,
    )) by {
        assert(sent.count(sale) == with_keys.count(sale) + below.count(sale));
        assert(with_keys.count(sale) == if lacks_key(sale) { 0 } else { sales.count(sale) });
        assert(below.count(sale) == if passes_all(is_below_one(), sale) {
            sales.count(sale)
        } else {
            0
        });
        assert(first.count(sale) == if passes_all(is_within(2, bound), sale) {
            sales.count(sale)
        } else {
            0
        });
        if sales.count(sale) > 0 {
            numbers_within_bound(sale, 2, bound);
            sales_below_one_pass(sale);
            sale_lacks_a_key(sale, returned, bound);
        }
    }
}

/// The sales to the customers with a key up to `bound`, but for some whose ticket has none of
/// the returns. `returned_with_tickets` sends the returns.
pub fn scan_first_sales(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    types: &Vec<Type>,
    returned_with_tickets: RecordBatchOperatorSpec,
    return_types: Ghost<Seq<Type>>,
    returned: Ghost<Rows>,
    bound: i32,
) -> (result: (RecordBatchOperatorSpec, Ghost<Rows>))
    requires
        has_readable_columns(table.column_types(), sale_positions()),
        types@ == pick_columns(table.column_types(), sale_positions()),
        types@ == seq![
            Type::Int32,
            Type::Int32,
            Type::Int32,
            Type::Int32,
            Type::Decimal { precision: 7, scale: 2 },
        ],
        returned_with_tickets.worker_count() == worker_count(*dispatcher),
        sends_exactly(returned_with_tickets, returned@, return_types@),
        1 < return_types@.len(),
        return_types@[1] == Type::Int32,
        0 <= bound <= MOST_CUSTOMERS,
        all_have(
            project(table_rows(table.rows_by_row_group()), sale_columns()),
            2,
            is_number_or_null(),
        ),
    ensures
        result.0.worker_count() == worker_count(*dispatcher),
        sends_exactly(result.0, result.1@, types@),
        has_all_but(
            result.1@,
            first_sales(
                project(table_rows(table.rows_by_row_group()), sale_columns()),
                bound as int,
            ),
            has_no_return(returned@),
        ),
{
    let ghost all = project(table_rows(table.rows_by_row_group()), sale_columns());
    let slot = create_boundary_slot(
        Ghost(Type::Int32),
        Ghost(|value: Value| value == Value::Integer(1)),
    );
    let numbers = send_numbers(dispatcher, bound, &slot);
    let columns = vec![2, 9, 3, 10, 13];
    let key_chains = vec![numbers, returned_with_tickets];
    let key_columns = vec![0, 1];
    let filter_columns = vec![2, 1];
    let ghost key_rows = seq![numbers_up_to(bound as int).to_multiset(), returned@];
    let ghost key_types = seq![seq![Type::Int32], return_types@];
    proof {
        assert(columns@ =~= sale_positions());
        assert(read_columns(sale_positions()) =~= sale_columns());
        assert(pick_columns(table.column_types(), sale_positions())[2]
            == table.column_types()[sale_positions()[2] as int]);
        assert(key_columns@ =~= seq![0usize, 1]);
        assert(filter_columns@ =~= seq![2usize, 1]);
        first_sales_are_sent(all, returned@, bound as int);
    }
    let with_keys = select_rows_with_keys(
        dispatcher,
        table,
        columns,
        types,
        key_chains,
        key_columns,
        filter_columns,
        Ghost(key_rows),
        Ghost(key_types),
    );
    let below = scan_sales_below_one(dispatcher, table, types, slot);
    let sales = unite_rows(with_keys, below, types);
    (sales, Ghost(sales_sent(all, returned@, bound as int)))
}

} // verus!
