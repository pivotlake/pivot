//! The chain that runs in place of the plan in `pivot_plan`. The scan reads the number out of each
//! document, and a filter comes after it.

use super::super::integer_equals::IntegerEquals;
use super::super::keep_rows::filter_rows;
#[cfg(verus_only)]
use super::super::keep_rows::passing_rows_are_needed;
#[cfg(verus_only)]
use super::super::query_definition::QueryDefinition;
#[cfg(verus_only)]
use super::pivot_plan::{
    accepts_constant_types, accepts_constants, accepts_functions, accepts_row, accepts_table_types,
    plan_output, table_count,
};
#[cfg(verus_only)]
use crate::facts::projected_rows::{
    fewer_rows_have_fewer_projected, filters_after_other_calculations_agree,
    passing_rows_are_made_from_needed_rows, projected_row_has_a_source,
};
#[cfg(verus_only)]
use crate::facts::table_rows::each_row_is_in_a_row_group;
#[cfg(verus_only)]
use crate::facts::variant_paths::{paths_can_be_read_as_one, values_at_paths_have_their_type};
use crate::pipeline::batch::Batch;
use crate::pipeline::chain::BoxedChain;
#[cfg(verus_only)]
use crate::pipeline::chain::Chain;
#[cfg(verus_only)]
use crate::pipeline::column_value::is_null_or;
#[cfg(verus_only)]
use crate::pipeline::extract::{cast_of, path_of};
#[cfg(not(verus_only))]
use crate::proved_plan::ProvedPlan;
#[cfg(verus_only)]
use crate::query::{rows_of_tables, rows_of_workers, table_rows};
#[cfg(verus_only)]
use crate::scan::parquet_table::{
    Table, has_types, projected_columns, read_types, rows_have_their_types,
};
use crate::scan::predicate::create_predicate_on_extract;
#[cfg(verus_only)]
use crate::scan::predicate::{ScanPredicate, conditions_of};
use crate::sql::compare_type::CompareType;
#[cfg(verus_only)]
use crate::sql::expression::{Expression, evaluate};
use crate::sql::function::PivotFunction;
#[cfg(verus_only)]
use crate::sql::operator::{evaluate_each, filter, passes_all, project};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, Projection, VariantExtract};
use parquet_engine::{
    ParquetTable, PushedPredicate, equality_predicates, table_input_with_filter_and_eq_predicates,
};
use planner::types::{Type, physical_arrow_type};
use std::sync::Arc;
use vstd::prelude::*;

#[cfg(not(verus_only))]
pub const PROVED_PLAN: ProvedPlan = ProvedPlan {
    output_definition: include_str!("pivot_plan.rs"),
    create_chain: answer_plan,
};

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The number in the document that a row of the table has.
spec fn number_in_document() -> Expression {
    Expression::ValueAtPath {
        variant: Box::new(Expression::Column(1)),
        path: seq!["row"@],
        as_type: Some(Type::Int64),
    }
}

/// What the scan reads of each row.
spec fn scanned_columns() -> Seq<Expression> {
    seq![Expression::Column(0), number_in_document()]
}

spec fn is_document_row(row: Row) -> bool {
    &&& row.len() == 2
    &&& is_null_or::<i64>(row, 0)
    &&& row[1] is Null || row[1] is Variant
}

/// The condition on what the scan reads.
spec fn passes_after_scan(constant: Value) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(1)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Constant(constant)),
    }
}

/// The same condition on a row of the table.
spec fn passes_in_table(constant: Value) -> Expression {
    Expression::Compare {
        left: Box::new(number_in_document()),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Constant(constant)),
    }
}

proof fn scanned_row_has_two_numbers(row: Row)
    requires
        is_document_row(row),
    ensures
        evaluate_each(scanned_columns(), row).len() == 2,
        evaluate_each(scanned_columns(), row)[0] == row[0],
        evaluate_each(scanned_columns(), row)[1] == evaluate(number_in_document(), row),
        is_null_or::<i64>(evaluate_each(scanned_columns(), row), 1),
{
    reveal_with_fuel(evaluate, 3);
    if let Value::Variant(variant) = row[1] {
        values_at_paths_have_their_type(variant, seq!["row"@], Type::Int64);
    }
}

/// The plan first reads what the document has at the path, and casts it to a number later.
proof fn plan_reads_the_same_number(row: Row, constants: Row)
    requires
        is_document_row(row),
    ensures
        ({
            let at_path = Expression::ValueAtPath {
                variant: Box::new(Expression::Column(1)),
                path: seq!["row"@],
                as_type: None,
            };
            let cast = Expression::ValueAtPath {
                variant: Box::new(Expression::Column(0)),
                path: seq![],
                as_type: Some(Type::Int64),
            };
            let condition = Expression::Compare {
                left: Box::new(cast),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Constant(constants[0])),
            };
            let between = evaluate_each(seq![at_path, Expression::Column(0)], row);
            let read = evaluate_each(scanned_columns(), row);
            &&& passes_all(seq![condition], between) == passes_all(
                seq![passes_after_scan(constants[0])],
                read,
            )
            &&& evaluate_each(seq![Expression::Column(1), cast], between) == read
        }),
{
    reveal_with_fuel(evaluate, 3);
    let at_path = Expression::ValueAtPath {
        variant: Box::new(Expression::Column(1)),
        path: seq!["row"@],
        as_type: None,
    };
    let cast = Expression::ValueAtPath {
        variant: Box::new(Expression::Column(0)),
        path: seq![],
        as_type: Some(Type::Int64),
    };
    let condition = Expression::Compare {
        left: Box::new(cast),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Constant(constants[0])),
    };
    let between = evaluate_each(seq![at_path, Expression::Column(0)], row);
    let read = evaluate_each(scanned_columns(), row);
    if let Value::Variant(variant) = row[1] {
        paths_can_be_read_as_one(variant, seq!["row"@], seq![], Some(Type::Int64));
        assert(seq!["row"@] + Seq::<Seq<char>>::empty() =~= seq!["row"@]);
    }
    assert(between[0] == evaluate(at_path, row));
    assert(between[1] == row[0]);
    assert(evaluate(cast, between) == read[1]);
    assert(evaluate_each(seq![Expression::Column(1), cast], between) =~= read);
    let after_scan = passes_after_scan(constants[0]);
    assert(evaluate(condition, between) == evaluate(after_scan, read));
    assert(seq![condition][0] == condition);
    assert(seq![after_scan][0] == after_scan);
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
            answer.can_send(sent, true) ==> rows_of_workers(sent) == plan_output(
                rows_of_tables(tables@),
                constants.rows()[0],
                functions@,
            ),
{
    let table = &tables[0];
    let constant = constants.read_column::<i64>(0).read(0).unwrap();
    let number = VariantExtract {
        path: vec!["row".to_owned()],
        as_type: Some(physical_arrow_type(&Type::Int64)),
    };
    let ghost value = constants.rows()[0][0];
    proof {
        assert(accepts_table_types(0, tables[0].column_types()));
        assert(path_of(number) =~= seq!["row"@]);
        assert(cast_of(number) == Some(Type::Int64));
        assert(value == Value::Integer(constant as int));
    }
    let mut predicates: Vec<PushedPredicate> = Vec::new();
    if let Some(equals) = create_predicate_on_extract(1, &number, CompareType::Equal, constant) {
        predicates.push(equals);
    }
    let pruned = Arc::new(table.prune_row_groups(&predicates));
    let equal = Arc::new(equality_predicates(&predicates));
    let projection = Projection { column_indices: vec![0, 1], extracts: vec![None, Some(number)] };
    let query = IntegerEquals { column: 1, constant, column_count: 2 };
    let ghost rows = table_rows(table.rows_by_row_group());
    let ghost scanned = project(rows, scanned_columns());
    let ghost types = seq![Type::Int64, Type::Int64];
    proof {
        assert(projected_columns(projection) =~= scanned_columns());
        assert(read_types(scanned_columns(), table.column_types()) =~= types);
        assert(query.conditions() =~= seq![passes_after_scan(value)]);
        rows_have_their_types(&**table);
        assert forall|row_group: int, i: int|
            0 <= row_group < table.rows_by_row_group().len() && 0 <= i
                < table.rows_by_row_group()[row_group].len() implies is_document_row(
            #[trigger] table.rows_by_row_group()[row_group][i],
        ) by {
            let row = table.rows_by_row_group()[row_group][i];
            assert(accepts_row(0, tables[0].rows_by_row_group()[row_group][i]));
            assert(has_types(row, table.column_types()));
            assert(table.column_types()[1] is Variant);
        }
        each_row_is_in_a_row_group(table.rows_by_row_group(), |row: Row| is_document_row(row));
        assert forall|row: Row| #[trigger] scanned.count(row) > 0 implies query.accepts(row) by {
            projected_row_has_a_source(rows, scanned_columns(), row);
            let source = choose|source: Row| #[trigger]
                rows.count(source) > 0 && evaluate_each(scanned_columns(), source) == row;
            scanned_row_has_two_numbers(source);
        }
        scan_has_the_passing_rows(
            rows,
            table_rows(pruned.rows_by_row_group()),
            value,
            predicates@,
            equal@,
        );
        plan_filters_the_scanned_rows(
            rows,
            rows_of_tables(tables@),
            constants.rows()[0],
            functions@,
        );
    }
    let batches = table_input_with_filter_and_eq_predicates(
        dispatcher,
        &pruned,
        projection,
        false,  // add_row_group_metadata
        None,
        None,
        equal,
    ).into_spec();
    filter_rows(batches, query, Ghost(types), Ghost(scanned))
}

/// The scan with `equal`, over the row groups that are left, has every row that passes.
proof fn scan_has_the_passing_rows(
    rows: Rows,
    left: Rows,
    constant: Value,
    predicates: Seq<PushedPredicate>,
    equal: Seq<parquet_engine::ScanEqualityPredicate>,
)
    requires
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_document_row(row),
        left.subset_of(rows),
        filter(rows, conditions_of(predicates)).subset_of(left),
        forall|i: int|
            0 <= i < predicates.len() ==> (#[trigger] predicates[i]).condition()
                == passes_in_table(constant),
        forall|i: int|
            0 <= i < equal.len() ==> conditions_of(predicates).contains(
                (#[trigger] equal[i]).condition(),
            ),
    ensures
        project(left, scanned_columns()).subset_of(project(rows, scanned_columns())),
        filter(project(rows, scanned_columns()), seq![passes_after_scan(constant)]).subset_of(
            project(filter(left, conditions_of(equal)), scanned_columns()),
        ),
{
    let columns = scanned_columns();
    let (in_table, after_scan) = (passes_in_table(constant), passes_after_scan(constant));
    assert forall|row: Row| #[trigger]
        rows.count(row) > 0 && passes_all(
            seq![after_scan],
            evaluate_each(columns, row),
        ) implies passes_all(seq![in_table], row) by {
        scanned_row_has_two_numbers(row);
        reveal_with_fuel(evaluate, 3);
        let read = evaluate_each(columns, row);
        assert(seq![after_scan][0] == after_scan);
        assert(evaluate(after_scan, read) == evaluate(in_table, row));
    }
    passing_rows_are_needed(in_table, rows, left, predicates, equal);
    passing_rows_are_made_from_needed_rows(rows, columns, seq![after_scan], seq![in_table]);
    fewer_rows_have_fewer_projected(
        filter(rows, seq![in_table]),
        filter(left, conditions_of(equal)),
        columns,
    );
    fewer_rows_have_fewer_projected(left, rows, columns);
}

/// Filtering what the scan reads returns the rows of the plan.
proof fn plan_filters_the_scanned_rows(
    rows: Rows,
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
)
    requires
        tables[0] == rows,
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_document_row(row),
    ensures
        filter(project(rows, scanned_columns()), seq![passes_after_scan(constants[0])])
            == plan_output(tables, constants, functions),
{
    let at_path = Expression::ValueAtPath {
        variant: Box::new(Expression::Column(1)),
        path: seq!["row"@],
        as_type: None,
    };
    let cast = Expression::ValueAtPath {
        variant: Box::new(Expression::Column(0)),
        path: seq![],
        as_type: Some(Type::Int64),
    };
    let condition = Expression::Compare {
        left: Box::new(cast),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Constant(constants[0])),
    };
    assert forall|row: Row| #[trigger] rows.count(row) > 0 implies {
        let between = evaluate_each(seq![at_path, Expression::Column(0)], row);
        let read = evaluate_each(scanned_columns(), row);
        &&& passes_all(seq![condition], between) == passes_all(
            seq![passes_after_scan(constants[0])],
            read,
        )
        &&& evaluate_each(seq![Expression::Column(1), cast], between) == read
    } by {
        plan_reads_the_same_number(row, constants);
    }
    filters_after_other_calculations_agree(
        rows,
        (
            seq![at_path, Expression::Column(0)],
            seq![condition],
            seq![Expression::Column(1), cast],
        ),
        (scanned_columns(), seq![passes_after_scan(constants[0])]),
    );
}

} // verus!
