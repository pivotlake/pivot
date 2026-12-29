//! The scan of the sales. It leaves out row groups in which every sale was shipped before the
//! first or after the last of the dates, once these two are published.

use super::delay_rows::is_shipped_on;
use super::keyed_rows::{has_key, is_row_with_key};
use crate::{accepts_row, accepts_table_types};
use arrow_array::RecordBatch;
use dispatch::{BoundarySlot, DataFlowDispatcher, Projection};
use parquet_engine::{ParquetTable, RowGroupFilter, table_input_with_filter_and_eq_predicates};
use planner::catalog::DynamicScanPredicate;
use planner::types::Type;
use sql_semantics::examples::scan_table::{a_scan_is_a_projection, rows_with_columns};
use sql_semantics::facts::arrivals::{rows_in, rows_of_workers_are_rows_of_batches};
use sql_semantics::facts::projected_rows::{
    fewer_rows_have_fewer_projected, project_both, projected_row_has_a_source,
};
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::facts::table_rows::passing_rows_are_read;
use sql_semantics::facts::whole_columns::{
    projection_reads_whole_columns, whole_columns_have_their_types,
};
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{BoxedChain, Chain, sends_types, worker_count};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::pipeline::slots::ValueSlot;
use sql_semantics::query::{rows_of_workers, table_rows};
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::scan::predicate::conditions_of;
use sql_semantics::scan::row_group_filter::{
    LeavesOutRowGroups, can_rule_out, condition_with, name_comparison, rows_to_read,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::operator::{evaluate_each, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The columns that are read of a sale: its ship date, its warehouse, its ship mode, its call
/// center and its date.
pub open spec fn sale_columns() -> Seq<usize> {
    seq![2, 14, 13, 11, 0]
}

/// The types of the columns that are read of the sales.
pub open spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Int32]
}

/// Whether `value` is a number that no key of `dates` is below.
pub open spec fn is_at_most_all(dates: Rows) -> spec_fn(Value) -> bool {
    |value: Value|
        value is Integer && forall|key: int| #[trigger]
            has_key(dates, 0, key) ==> value->Integer_0 <= key
}

/// Whether `value` is a number that no key of `dates` is above.
pub open spec fn is_at_least_all(dates: Rows) -> spec_fn(Value) -> bool {
    |value: Value|
        value is Integer && forall|key: int| #[trigger]
            has_key(dates, 0, key) ==> value->Integer_0 >= key
}

/// Where the first and the last key of some dates are published.
pub struct DateBounds {
    pub first: Arc<BoundarySlot>,
    pub last: Arc<BoundarySlot>,
}

impl DateBounds {
    /// Whether the first slot is for a number that no key of `dates` is below, and the last one
    /// for a number that none is above.
    pub open spec fn are_of(&self, dates: Rows) -> bool {
        &&& self.first.value_type() == Type::Int32
        &&& self.last.value_type() == Type::Int32
        &&& forall|value: Value| #[trigger]
            self.first.allows(value) ==> is_at_most_all(dates)(value)
        &&& forall|value: Value| is_at_most_all(dates)(value) ==> #[trigger] self.first.allows(value)
        &&& forall|value: Value| #[trigger]
            self.last.allows(value) ==> is_at_least_all(dates)(value)
        &&& forall|value: Value| is_at_least_all(dates)(value) ==> #[trigger] self.last.allows(value)
    }
}

/// Whether a row of the table of the sales has a ship date that is one of the dates.
spec fn has_ship_date(dates: Rows) -> spec_fn(Row) -> bool {
    |row: Row| row[2] is Integer && has_key(dates, 0, row[2]->Integer_0)
}

/// A scan that leaves out row groups by the two bounds reads every sale that was shipped on one
/// of the dates.
proof fn sales_on_the_dates_are_read(
    table: &ParquetTable,
    filter: Option<RowGroupFilter>,
    predicates: Seq<DynamicScanPredicate>,
    dates: Rows,
)
    requires
        predicates.len() == 2,
        predicates[0].column_idx == 2,
        name_comparison(predicates[0].compare_type) is GreaterEqual,
        forall|value: Value| #[trigger]
            predicates[0].slot.allows(value) ==> is_at_most_all(dates)(value),
        predicates[1].column_idx == 2,
        name_comparison(predicates[1].compare_type) is LessEqual,
        forall|value: Value| #[trigger]
            predicates[1].slot.allows(value) ==> is_at_least_all(dates)(value),
        filter matches Some(filter) ==> forall|row_group: int|
            0 <= row_group < table.rows_by_row_group().len() && #[trigger] filter.can_leave_out(
                table.row_group(row_group),
            ) ==> exists|i: int|
                0 <= i < predicates.len() && can_rule_out(
                    #[trigger] predicates[i],
                    table.rows_by_row_group()[row_group],
                ),
        forall|row_group: int, i: int|
            0 <= row_group < table.rows_by_row_group().len() && 0 <= i
                < table.rows_by_row_group()[row_group].len() ==> accepts_row(
                1,
                #[trigger] table.rows_by_row_group()[row_group][i],
            ),
    ensures
        rows_to_read(table, filter).subset_of(table_rows(table.rows_by_row_group())),
        table_rows(table.rows_by_row_group()).filter(has_ship_date(dates)).subset_of(
            rows_to_read(table, filter),
        ),
{
    let row_groups = table.rows_by_row_group();
    let passes = has_ship_date(dates);
    if let Some(filter) = filter {
        assert forall|row_group: int, i: int|
            0 <= row_group < row_groups.len() && 0 <= i < row_groups[row_group].len()
                && filter.can_leave_out(table.row_group(row_group)) implies !passes(
            #[trigger] row_groups[row_group][i],
        ) by {
            let row = row_groups[row_group][i];
            let p = choose|p: int|
                0 <= p < predicates.len() && can_rule_out(
                    #[trigger] predicates[p],
                    row_groups[row_group],
                );
            let predicate = predicates[p];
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
            assert(accepts_row(1, row));
            reveal_with_fuel(evaluate, 2);
            assert(evaluate(condition_with(predicate, value), row) == compare(
                row[2],
                name_comparison(predicate.compare_type),
                value,
            ));
        }
    }
    passing_rows_are_read(table, filter, passes);
}

/// The columns that the scan sends of the sales on the dates are those of all such sales.
proof fn needed_sales_arrive(all: Rows, read: Rows, dates: Rows)
    requires
        read.subset_of(all),
        all.filter(has_ship_date(dates)).subset_of(read),
    ensures
        ({
            let columns = read_columns(sale_columns());
            &&& project(read, columns).subset_of(project(all, columns))
            &&& project(all, columns).filter(is_shipped_on(dates)).subset_of(project(read, columns))
        }),
{
    let columns = read_columns(sale_columns());
    let others = all.sub(read);
    fewer_rows_have_fewer_projected(read, all, columns);
    assert(all =~= read.add(others));
    project_both(read, others, columns);
    let needed = project(all, columns).filter(is_shipped_on(dates));
    assert forall|sale: Row| #[trigger] needed.count(sale) <= project(read, columns).count(sale) by {
        if needed.count(sale) > 0 && project(others, columns).count(sale) > 0 {
            projected_row_has_a_source(others, columns, sale);
            let source = choose|source: Row| #[trigger]
                others.count(source) > 0 && evaluate_each(columns, source) == sale;
            assert(sale[0] == source[2]);
            assert(has_ship_date(dates)(source));
            let passing = all.filter(has_ship_date(dates));
            assert(passing.count(source) <= read.count(source));
        }
    }
}

/// Reads the sales. It can leave out sales that were shipped on none of `dates`.
pub fn scan_sales_on_dates(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    bounds: &DateBounds,
    dates: Ghost<Rows>,
) -> (batches: BoxedChain<RecordBatch>)
    requires
        accepts_table_types(1, table.column_types()),
        forall|row_group: int, i: int|
            0 <= row_group < table.rows_by_row_group().len() && 0 <= i
                < table.rows_by_row_group()[row_group].len() ==> accepts_row(
                1,
                #[trigger] table.rows_by_row_group()[row_group][i],
            ),
        bounds.are_of(dates@),
    ensures
        batches.worker_count() == worker_count(*dispatcher),
        sends_types(batches, sale_types()),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            batches.can_send(sent, is_finished) ==> {
                let arrived = rows_of_items(sent.flatten_alt(), rows_in());
                let sales = rows_with_columns(table.rows_by_row_group(), sale_columns());
                &&& sent.len() == batches.worker_count()
                &&& arrived.subset_of(sales)
                &&& is_finished ==> sales.filter(is_shipped_on(dates@)).subset_of(arrived)
            },
{
    let ghost all = table_rows(table.rows_by_row_group());
    let ghost sales = rows_with_columns(table.rows_by_row_group(), sale_columns());
    let predicates = vec![
        DynamicScanPredicate {
            column_idx: 2,
            compare_type: planner::expression::CompareType::GreaterEqual,
            slot: bounds.first.clone(),
        },
        DynamicScanPredicate {
            column_idx: 2,
            compare_type: planner::expression::CompareType::LessEqual,
            slot: bounds.last.clone(),
        },
    ];
    let ghost given = predicates@;
    let filter = table.build_row_group_filter(predicates);
    let columns = vec![2, 14, 13, 11, 0];
    assert(columns@ =~= sale_columns());
    let projection = Projection { column_indices: columns, extracts: Vec::new() };
    let no_conditions = Arc::new(Vec::new());
    let ghost to_read = rows_to_read(&**table, filter);
    proof {
        sales_on_the_dates_are_read(&**table, filter, given, dates@);
        needed_sales_arrive(all, to_read, dates@);
        assert(sql_semantics::sql::operator::filter(to_read, conditions_of(no_conditions@))
            =~= to_read);
        projection_reads_whole_columns(&projection);
        whole_columns_have_their_types(sale_columns(), table.column_types());
        a_scan_is_a_projection(table.rows_by_row_group(), sale_columns());
        assert(pick_columns(table.column_types(), sale_columns()) =~= sale_types());
    }
    let batches = table_input_with_filter_and_eq_predicates(
        dispatcher,
        table,
        projection,
        false,  // add_row_group_metadata
        filter,
        None,
        no_conditions,
    ).into_spec();
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            batches.can_send(sent, is_finished) implies {
            let arrived = rows_of_items(sent.flatten_alt(), rows_in());
            &&& sent.len() == batches.worker_count()
            &&& arrived.subset_of(sales)
            &&& is_finished ==> sales.filter(is_shipped_on(dates@)).subset_of(arrived)
        } by {
            rows_of_workers_are_rows_of_batches(sent);
        }
    }
    batches
}

} // verus!
