//! Two chains that can run in place of the plan in `pivot_plan`.

use super::filter_query::answer_query;
use super::integer_equals::IntegerEquals;
use super::keep_rows::scan_and_filter;
#[cfg(verus_only)]
use super::pivot_plan::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_output, table_count,
};
#[cfg(verus_only)]
use super::query_definition::{QueryDefinition, accepts_table};
#[cfg(verus_only)]
use crate::facts::properties::project_adds_a_row;
use crate::pipeline::batch::Batch;
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::Chain;
#[cfg(verus_only)]
use crate::pipeline::column_value::is_null_or;
#[cfg(not(verus_only))]
use crate::proved_plan::ProvedPlan;
#[cfg(verus_only)]
use crate::query::{rows_of_tables, rows_of_workers, table_rows};
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
#[cfg(verus_only)]
use crate::sql::expression::{CompareType, Expression, evaluate};
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, filter, passes_all, project};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::DataFlowDispatcher;
use parquet_engine::ParquetTable;
use std::sync::Arc;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

#[cfg(not(verus_only))]
pub const PROVED_PLAN: ProvedPlan = ProvedPlan {
    output_definition: include_str!("pivot_plan.rs"),
    create_chain: answer_plan,
};

#[cfg(not(verus_only))]
pub const PROVED_SCAN: ProvedPlan = ProvedPlan {
    output_definition: include_str!("pivot_plan.rs"),
    create_chain: scan_for_plan,
};

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The columns in the order in which the plan reads them, and in which it returns them:
/// both swap the first two.
spec fn swapped_columns() -> Seq<Expression> {
    seq![Expression::Column(1), Expression::Column(0), Expression::Column(2)]
}

/// Filtering the rows with swapped columns, and then swapping them back, is filtering the
/// rows as they are.
proof fn filter_does_not_need_swapped_columns(
    input: Rows,
    conditions: Seq<Expression>,
    conditions_on_swapped: Seq<Expression>,
)
    requires
        forall|row: Row| #[trigger]
            input.count(row) > 0 ==> {
                &&& row.len() == 3
                &&& passes_all(conditions, row) == passes_all(
                    conditions_on_swapped,
                    evaluate_each(swapped_columns(), row),
                )
            },
    ensures
        project(
            filter(project(input, swapped_columns()), conditions_on_swapped),
            swapped_columns(),
        ) == filter(input, conditions),
    decreases input.len(),
{
    let columns = swapped_columns();
    if input.len() == 0 {
        assert(input =~= Multiset::empty());
        assert(filter(input, conditions) =~= Multiset::empty());
        assert(filter(input, conditions_on_swapped) =~= Multiset::empty());
    } else {
        let row = input.choose();
        let others = input.remove(row);
        let swapped = evaluate_each(columns, row);
        assert(input.count(row) > 0);
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies input.count(other)
            > 0 by {}
        filter_does_not_need_swapped_columns(others, conditions, conditions_on_swapped);
        assert(evaluate_each(columns, swapped) =~= row);
        let passing = filter(project(others, columns), conditions_on_swapped);
        let all_passing = filter(project(input, columns), conditions_on_swapped);
        assert(others.insert(row) =~= input);
        if passes_all(conditions, row) {
            assert(all_passing =~= passing.insert(swapped));
            project_adds_a_row(passing, columns, swapped);
            assert(filter(input, conditions) =~= filter(others, conditions).insert(row));
        } else {
            assert(all_passing =~= passing);
            assert(filter(input, conditions) =~= filter(others, conditions));
        }
    }
}

/// Every row of the table is in one of its row groups.
proof fn rows_of_table_are_accepted(table: Seq<Seq<Row>>, row: Row)
    requires
        forall|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> accepts_row(
                0,
                #[trigger] table[row_group][i],
            ),
        table_rows(table).count(row) > 0,
    ensures
        accepts_row(0, row),
    decreases table.len(),
{
    if table.len() > 0 {
        let last = table.last();
        if last.to_multiset().count(row) > 0 {
            assert(last.contains(row));
            let i = last.index_of(row);
            assert(accepts_row(0, table[table.len() - 1][i]));
        } else {
            let others = table.drop_last();
            assert forall|row_group: int, i: int|
                0 <= row_group < others.len() && 0 <= i
                    < others[row_group].len() implies accepts_row(
                0,
                #[trigger] others[row_group][i],
            ) by {
                assert(accepts_row(0, table[row_group][i]));
            }
            rows_of_table_are_accepted(others, row);
        }
    }
}

/// `query` returns the rows of the plan.
proof fn query_returns_the_rows_of_the_plan(
    query: IntegerEquals,
    table: Seq<Seq<Row>>,
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
)
    requires
        tables[0] == table_rows(table),
        accepts_constants(constants),
        query.column == 1,
        query.column_count == 3,
        constants[0] == Value::Integer(query.constant as int),
        forall|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> accepts_row(
                0,
                #[trigger] table[row_group][i],
            ),
    ensures
        query.expected_output(table_rows(table)) == plan_output(tables, constants, functions),
{
    let rows = table_rows(table);
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies row.len() == 3 by {
        rows_of_table_are_accepted(table, row);
    }
    let constant = Expression::Constant(constants[0]);
    let on_swapped = Expression::Compare {
        left: Box::new(Expression::Column(0)),
        compare_type: CompareType::Equal,
        right: Box::new(constant),
    };
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies passes_all(
        query.conditions(),
        row,
    ) == passes_all(seq![on_swapped], evaluate_each(swapped_columns(), row)) by {
        let on_row = query.conditions()[0];
        let swapped = evaluate_each(swapped_columns(), row);
        assert(swapped[0] == row[1]);
        reveal_with_fuel(evaluate, 3);
        assert(evaluate(on_swapped, swapped) == evaluate(on_row, row));
        assert(seq![on_swapped][0] == on_swapped);
    }
    filter_does_not_need_swapped_columns(rows, query.conditions(), seq![on_swapped]);
}

/// The query that returns the rows of the plan, for the constants of the plan.
fn read_query(
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
) -> (query: IntegerEquals)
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
        query.accepts_types(tables[0].column_types()),
        accepts_table(query, tables[0].rows_by_row_group()),
        query.expected_output(table_rows(tables[0].rows_by_row_group())) == plan_output(
            rows_of_tables(tables@),
            constants.rows()[0],
            functions@,
        ),
{
    let table = &tables[0];
    let constant = constants.read_column::<i64>(0).read(0).unwrap();
    let query = IntegerEquals { column: 1, constant, column_count: 3 };
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(accepts_table(query, table.rows_by_row_group()));
        query_returns_the_rows_of_the_plan(
            query,
            table.rows_by_row_group(),
            rows_of_tables(tables@),
            constants.rows()[0],
            functions@,
        );
    }
    query
}

/// Returns the rows that the plan returns, and only reads the other columns of rows that pass.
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
            answer.can_send(sent, true) ==> rows_of_workers(sent) == plan_output(
                rows_of_tables(tables@),
                constants.rows()[0],
                functions@,
            ),
{
    answer_query(dispatcher, read_query(constants, tables, functions), &tables[0])
}

/// Returns the rows that the plan returns, with pivot's scan and a filter.
pub fn scan_for_plan(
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
            answer.can_send(sent, true) ==> rows_of_workers(sent) == plan_output(
                rows_of_tables(tables@),
                constants.rows()[0],
                functions@,
            ),
{
    scan_and_filter(dispatcher, read_query(constants, tables, functions), &tables[0])
}

} // verus!
