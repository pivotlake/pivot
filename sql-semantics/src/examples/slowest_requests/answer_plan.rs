//! The chain that runs in place of the plan in `pivot_plan`. Once enough rows have arrived, the
//! scan leaves out row groups that only have faster requests. It reads those with the slowest ones
//! first.

#[cfg(verus_only)]
use super::pivot_plan::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_answers, table_count,
};
#[cfg(verus_only)]
use crate::facts::projected_rows::all_columns_are_the_row;
#[cfg(verus_only)]
use crate::facts::sorted_rows::{
    can_be_ordered, rows_before, rows_come_before_what_is_after_the_bound,
    the_first_rows_are_enough, typed_rows_can_be_ordered,
};
#[cfg(verus_only)]
use crate::facts::table_rows::{each_row_is_in_a_row_group, passing_rows_are_read};
#[cfg(verus_only)]
use crate::facts::whole_columns::{projection_reads_whole_columns, whole_columns_have_their_types};
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::pick_columns;
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types};
#[cfg(verus_only)]
use crate::pipeline::slots::ValueSlot;
use crate::pipeline::slots::create_boundary_slot;
#[cfg(verus_only)]
use crate::pipeline::sort::{
    bounds_first_rows, can_be_sorted, can_publish_bound, sort_all, sort_key,
};
#[cfg(not(verus_only))]
use crate::proved_plan::ProvedPlan;
#[cfg(verus_only)]
use crate::query::{arrive_in_order, is_an_answer, rows_of_tables, rows_of_workers, table_rows};
#[cfg(verus_only)]
use crate::scan::parquet_table::{Table, has_types};
#[cfg(verus_only)]
use crate::scan::predicate::conditions_of;
#[cfg(verus_only)]
use crate::scan::row_group_filter::{
    LeavesOutRowGroups, can_rule_out, condition_with, name_comparison, rows_to_read,
};
#[cfg(verus_only)]
use crate::sql::expression::{Expression, compare, evaluate};
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, project, read_columns};
#[cfg(verus_only)]
use crate::sql::order::{SortKey, has_value_before, limit, sort};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, OrderBy, Projection};
#[cfg(verus_only)]
use parquet_engine::RowGroupFilter;
use parquet_engine::{ParquetTable, ScanOrder, table_input_with_filter_and_eq_predicates};
use planner::catalog::DynamicScanPredicate;
use planner::expression::CompareType;
#[cfg(verus_only)]
use planner::types::Type;
use std::sync::Arc;
use vstd::prelude::*;

#[cfg(not(verus_only))]
pub const PROVED_PLAN: ProvedPlan = ProvedPlan {
    output_definition: include_str!("pivot_plan.rs"),
    create_chain: answer_plan,
};

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// `ORDER BY latency DESC, id`
spec fn slowest_first() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(1), is_descending: true, has_nulls_first: false },
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: false },
    ]
}

spec fn row_types() -> Seq<Type> {
    seq![Type::Int64, Type::Int64]
}

/// Enough slower requests come before one that does not pass the condition of the scan.
proof fn a_faster_request_is_not_needed(
    all: Rows,
    predicate: DynamicScanPredicate,
    row_count: int,
    value: Value,
    row: Row,
)
    requires
        can_be_ordered(all, slowest_first()),
        predicate.column_idx == 1,
        predicate.compare_type is GreaterEqual,
        bounds_first_rows(all, slowest_first()[0], row_count, value),
        forall|row: Row| #[trigger] all.count(row) > 0 ==> has_types(row, row_types()),
        all.count(row) > 0,
        evaluate(condition_with(predicate, value), row) != Value::Boolean(true),
    ensures
        rows_before(all, slowest_first(), row).len() >= row_count,
{
    let keys = slowest_first();
    let with_value = choose|other: Row| #[trigger]
        all.count(other) > 0 && evaluate(keys[0].expression, other) == value;
    assert(has_types(row, row_types()) && has_types(with_value, row_types()));
    assert(row_types()[1] == Type::Int64);
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(condition_with(predicate, value), row) == compare(
        row[1],
        name_comparison(predicate.compare_type),
        value,
    ));
    rows_come_before_what_is_after_the_bound(all, keys, row_count, value, row);
}

/// The scan has the first `row_count` rows if it leaves out row groups by a latency that this many
/// rows have at least.
proof fn the_slowest_requests_are_read(
    table: &ParquetTable,
    filter: Option<RowGroupFilter>,
    predicate: DynamicScanPredicate,
    row_count: int,
)
    requires
        can_be_ordered(table_rows(table.rows_by_row_group()), slowest_first()),
        forall|row: Row| #[trigger]
            table_rows(table.rows_by_row_group()).count(row) > 0 ==> has_types(row, row_types()),
        predicate.column_idx == 1,
        predicate.compare_type is GreaterEqual,
        forall|value: Value| #[trigger]
            predicate.slot.allows(value) ==> bounds_first_rows(
                table_rows(table.rows_by_row_group()),
                slowest_first()[0],
                row_count,
                value,
            ),
        filter matches Some(filter) ==> forall|row_group: int|
            0 <= row_group < table.rows_by_row_group().len() && #[trigger] filter.can_leave_out(
                table.row_group(row_group),
            ) ==> can_rule_out(predicate, table.rows_by_row_group()[row_group]),
    ensures
        ({
            let (all, read) = (table_rows(table.rows_by_row_group()), rows_to_read(table, filter));
            &&& read.subset_of(all)
            &&& forall|row: Row| #[trigger]
                read.count(row) < all.count(row) ==> rows_before(all, slowest_first(), row).len()
                    >= row_count
        }),
{
    let row_groups = table.rows_by_row_group();
    let (all, keys) = (table_rows(row_groups), slowest_first());
    let is_needed = |row: Row| rows_before(all, keys, row).len() < row_count;
    if let Some(filter) = filter {
        assert forall|row_group: int, i: int|
            0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len()
                && filter.can_leave_out(table.row_group(row_group)) implies !is_needed(
            #[trigger] row_groups[row_group][i],
        ) by {
            assert(can_rule_out(predicate, row_groups[row_group]));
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
            rows_of_the_table_are_counted(row_groups, row_group, i);
            a_faster_request_is_not_needed(
                all,
                predicate,
                row_count,
                value,
                row_groups[row_group][i],
            );
        }
    }
    passing_rows_are_read(table, filter, is_needed);
    assert forall|row: Row| #[trigger] rows_to_read(table, filter).count(row) < all.count(
        row,
    ) implies rows_before(all, keys, row).len() >= row_count by {
        if is_needed(row) {
            assert(all.filter(is_needed).count(row) == all.count(row));
        }
    }
}

proof fn reading_both_columns_changes_nothing(rows: Rows, columns: Seq<usize>)
    requires
        columns == seq![0usize, 1usize],
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> row.len() == 2,
    ensures
        project(rows, read_columns(columns)) == rows,
{
    let expressions = read_columns(columns);
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies evaluate_each(
        expressions,
        row,
    ) == row by {
        assert(evaluate_each(expressions, row) =~= row);
    }
    all_columns_are_the_row(rows, expressions);
}

/// What `row_count` of some rows come up to, that many of all rows come up to.
proof fn more_rows_have_the_same_bound(
    some: Rows,
    all: Rows,
    key: SortKey,
    row_count: int,
    value: Value,
)
    requires
        some.subset_of(all),
        bounds_first_rows(some, key, row_count, value),
    ensures
        bounds_first_rows(all, key, row_count, value),
{
    let comes_up_to = |row: Row|
        {
            let own = evaluate(key.expression, row);
            own == value || has_value_before(key, own, value)
        };
    let row = choose|row: Row| #[trigger]
        some.count(row) > 0 && evaluate(key.expression, row) == value;
    assert(all.count(row) > 0);
    let others = all.filter(comes_up_to).sub(some.filter(comes_up_to));
    assert(some.filter(comes_up_to).add(others) =~= all.filter(comes_up_to));
}

proof fn rows_of_the_table_are_counted(table: Seq<Seq<Row>>, row_group: int, i: int)
    requires
        0 <= row_group < table.len(),
        0 <= i < table[row_group].len(),
    ensures
        table_rows(table).count(table[row_group][i]) > 0,
    decreases table.len(),
{
    if row_group < table.len() - 1 {
        rows_of_the_table_are_counted(table.drop_last(), row_group, i);
    } else {
        assert(table.last().to_multiset().contains(table[row_group][i]));
    }
}

/// The first of the rows that arrived are those of the plan.
proof fn the_first_rows_are_the_answer(
    all: Rows,
    read: Rows,
    arrived: Rows,
    (tables, constants, functions): (Seq<Rows>, Row, Seq<PivotFunction>),
    output: Seq<Row>,
)
    requires
        tables[0] == all,
        read.subset_of(arrived),
        arrived.subset_of(all),
        can_be_ordered(all, slowest_first()),
        forall|row: Row| #[trigger] all.count(row) > 0 ==> row.len() == 2,
        constants[0] matches Value::Integer(row_count) && row_count >= 0,
        constants[1] matches Value::Integer(skipped) && skipped >= 0,
        forall|row: Row| #[trigger]
            read.count(row) < all.count(row) ==> rows_before(all, slowest_first(), row).len()
                >= constants[0]->Integer_0 + constants[1]->Integer_0,
        limit(sort(arrived, slowest_first()), constants[0], constants[1])(output),
    ensures
        plan_answers(tables, constants, functions)(output),
{
    let page = (constants[0]->Integer_0, constants[1]->Integer_0);
    the_first_rows_are_enough(all, arrived, slowest_first(), page, output);
    reading_both_columns_changes_nothing(all, seq![0, 1]);
    assert(read_columns(seq![0, 1]) =~= seq![Expression::Column(0), Expression::Column(1)]);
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
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) ==> is_an_answer(
                sent,
                plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
            ),
{
    let table = &tables[0];
    let row_count = constants.read_column::<i64>(0).read(0).unwrap();
    let skipped = constants.read_column::<i64>(1).read(0).unwrap();
    assert(constants.rows()[0][0] == Value::Integer(row_count as int));
    assert(constants.rows()[0][1] == Value::Integer(skipped as int));
    let (row_count, skipped) = (row_count as usize, skipped as usize);
    let ghost row_groups = table.rows_by_row_group();
    let ghost all = table_rows(row_groups);
    let ghost types = row_types();
    let ghost keys = slowest_first();
    let order_by = vec![OrderBy::new(1, true, false), OrderBy::new(0, false, false)];
    proof {
        assert(accepts_table_types(0, table.column_types()));
        assert(table.column_types() =~= types);
        assert forall|row_group: int, i: int|
            0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len() implies {
            has_types(#[trigger] row_groups[row_group][i], types)
        } by {
            assert(accepts_row(0, row_groups[row_group][i]));
        }
        each_row_is_in_a_row_group(row_groups, |row: Row| has_types(row, types));
        assert(order_by@.map_values(|column: OrderBy| sort_key(column)) =~= keys);
        assert(can_be_sorted(types, order_by@));
        typed_rows_can_be_ordered(all, types, order_by@);
    }
    let last_latency = create_boundary_slot(
        Ghost(Type::Int64),
        Ghost(|value: Value| bounds_first_rows(all, keys[0], row_count + skipped, value)),
    );
    let predicate = DynamicScanPredicate {
        column_idx: 1,
        compare_type: CompareType::GreaterEqual,
        slot: last_latency.clone(),
    };
    let ghost given = predicate;
    let filter = table.build_row_group_filter(vec![predicate]);
    let columns = vec![0, 1];
    assert(columns@ =~= seq![0usize, 1usize]);
    let projection = Projection { column_indices: columns, extracts: Vec::new() };
    let no_conditions = Arc::new(Vec::new());
    let ghost read = rows_to_read(&**table, filter);
    proof {
        the_slowest_requests_are_read(&**table, filter, given, row_count + skipped);
        assert(crate::sql::operator::filter(read, conditions_of(no_conditions@)) =~= read);
        projection_reads_whole_columns(&projection);
        whole_columns_have_their_types(columns@, types);
        assert(pick_columns(types, columns@) =~= types);
        reading_both_columns_changes_nothing(all, columns@);
        reading_both_columns_changes_nothing(read, columns@);
    }
    let rows = table_input_with_filter_and_eq_predicates(
        dispatcher,
        table,
        projection,
        false,  // add_row_group_metadata
        filter,
        Some(ScanOrder { column_idx: 1, descending: true }),
        no_conditions,
    );
    let slot = if row_count + skipped > 0 {
        Some(last_latency.clone())
    } else {
        None
    };
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool, value: Value|
            #[trigger] rows.can_send(sent, is_finished) && #[trigger] bounds_first_rows(
                rows_of_workers(sent),
                keys[0],
                row_count + skipped,
                value,
            ) implies last_latency.allows(value) by {
            more_rows_have_the_same_bound(
                rows_of_workers(sent),
                all,
                keys[0],
                row_count + skipped,
                value,
            );
        }
        assert(sort_key(order_by[0]) == keys[0]);
        assert(sends_types(rows, types));
        assert(row_count + skipped > 0 ==> can_publish_bound(
            *last_latency,
            rows,
            types,
            order_by@,
            row_count + skipped,
        ));
    }
    let answer = rows.order_by_limit_offset(order_by, row_count, skipped, slot);
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            answer.can_send(sent, true) implies is_an_answer(
            sent,
            plan_answers(rows_of_tables(tables@), constants.rows()[0], functions@),
        ) by {
            let (taken, output) = choose|taken: Seq<Seq<RecordBatch>>, output: Seq<Row>|
                {
                    &&& #[trigger] rows.can_send(taken, true)
                    &&& limit(
                        sort_all(taken, order_by@),
                        Value::Integer(row_count as int),
                        Value::Integer(skipped as int),
                    )(output)
                    &&& #[trigger] arrive_in_order(sent, output)
                };
            the_first_rows_are_the_answer(
                all,
                read,
                rows_of_workers(taken),
                (rows_of_tables(tables@), constants.rows()[0], functions@),
                output,
            );
        }
    }
    answer.into_spec()
}

} // verus!
