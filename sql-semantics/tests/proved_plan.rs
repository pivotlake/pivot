//! Runs a proved chain in place of the plan that pivot made for a query.

mod common;
mod planning;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, Scalar};
use common::{create_rows, sort_rows, write_table};
use dispatch::{DataFlowDispatcher, Dispatch, RecordBatchOperatorSpec};
use parquet_engine::{
    DataFileDeletes, ParquetBackedTable, ParquetTable, ParquetTableBinding, ScanSelection,
    load_scanned_row_groups,
};
use planner::catalog::{Column, Result as CatalogResult, TableReference, TableRevision};
use planner::expression::Expression;
use planner::output_definition::OutputDefinition;
use planner::types::Type;
use planner::{DEFAULT_DATASTORE_NAME, DEFAULT_SCHEMA_NAME};
use planning::{TestCatalog, create_planner, plan, plan_over, run_both_ways, write_tables};
use sql_semantics::examples::answer_plan::{PROVED_PLAN, PROVED_SCAN};
use sql_semantics::pipeline::chain::BoxedChain;
use sql_semantics::proved_plan::{Error, ProvedQuery};
use sql_semantics::sql::function::PivotFunction;
use std::collections::HashMap;
use std::sync::Arc;
use tempfile::TempDir;

#[test]
fn returns_the_rows_of_the_plan_for_any_constant() {
    let rows = create_rows(500_000);
    for (proved_plan, constant) in [
        (&PROVED_PLAN, 7),
        (&PROVED_PLAN, 4_321),
        (&PROVED_SCAN, 7),
        (&PROVED_SCAN, 4_321),
    ] {
        let sql = format!("SELECT * FROM test_table WHERE hundreds = {constant}");

        let (expected, answer) = run_both_ways(proved_plan, &[("test_table", &rows)], &sql);

        let expected = sort_rows(&expected);
        assert!(expected.num_rows() > 0);
        assert_eq!(sort_rows(&answer.unwrap()), expected);
    }
}

#[test]
fn reads_only_the_row_groups_that_can_have_a_row_for_the_arguments() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let rows = create_rows(500_000);
    let (_directories, tables) = write_tables(&dispatch, &[("test_table", &rows)]);
    // A file is found again by its path.
    let path = tables["test_table"].table_reference().table;
    let tables = tables.into_values().map(|table| (path.clone(), table));
    let catalog = Arc::new(TestCatalog(tables.collect()));
    let sql = format!("SELECT * FROM \"{path}\" WHERE hundreds = ?");
    let plan = create_planner().plan_function(&sql, &["BIGINT".to_string()], catalog.clone());
    let query = ProvedQuery {
        definition: plan.unwrap().define_output().unwrap(),
        create_chain: PROVED_PLAN.create_chain,
    };
    let arguments = [Scalar::new(Arc::new(Int64Array::from(vec![4_321])) as _)];

    let tables = query.definition.bind_tables(catalog.as_ref(), &arguments);
    let tables = tables.unwrap();
    let chain = query.create_chain_for(&tables, &arguments, dispatch.dispatcher());
    let answer = sort_rows(&chain.unwrap().collect().unwrap());

    let row_groups = load_scanned_row_groups(tables[0].as_ref()).unwrap();
    let hundreds = answer.column(1).as_primitive::<Int64Type>().values();
    dispatch.exit();
    assert_eq!(row_groups.unwrap().row_groups().len(), 1);
    // The value is NULL in 33 of the 100 rows.
    assert_eq!(hundreds.as_ref(), [4_321; 67]);
}

/// Defines a function that selects all rows of a table of `create_rows` which pass
/// `first_conditions`, and then all that pass `second_conditions`. Its arguments are integers.
fn define_two_scans(
    dispatch: &Dispatch,
    first_conditions: &str,
    second_conditions: &str,
    argument_count: usize,
) -> (Vec<TempDir>, Arc<TestCatalog>, OutputDefinition) {
    let rows = create_rows(500_000);
    let (directories, tables) = write_tables(dispatch, &[("test_table", &rows)]);
    // A file is found again by its path.
    let path = tables["test_table"].table_reference().table;
    let tables = tables.into_values().map(|table| (path.clone(), table));
    let catalog = Arc::new(TestCatalog(tables.collect()));
    let sql = format!(
        "SELECT * FROM \"{path}\" WHERE {first_conditions}
        UNION ALL SELECT * FROM \"{path}\" WHERE {second_conditions}"
    );
    let argument_types = vec!["BIGINT".to_string(); argument_count];
    let plan = create_planner().plan_function(&sql, &argument_types, catalog.clone());
    let definition = plan.unwrap().define_output().unwrap();
    (directories, catalog, definition)
}

fn create_arguments(arguments: &[i64]) -> Vec<Scalar<ArrayRef>> {
    let arguments = arguments.iter();
    arguments
        .map(|argument| Scalar::new(Arc::new(Int64Array::from(vec![*argument])) as ArrayRef))
        .collect()
}

/// Stands for code that is proved for two scans of one table that both keep the rows with the
/// value of the first argument, with what its definition says about them: it reads the table of
/// the first scan for both. It leaves the second argument alone.
fn answer_both_scans_from_the_first_table(
    dispatcher: &DataFlowDispatcher,
    constants: &RecordBatch,
    tables: &[Arc<ParquetTable>],
    functions: &[PivotFunction],
) -> BoxedChain<RecordBatch> {
    assert!(Arc::ptr_eq(&tables[0], &tables[1]));
    let scan = || (PROVED_PLAN.create_chain)(dispatcher, constants, &tables[..1], functions);
    scan().union_all([scan()]).boxed()
}

#[test]
fn hands_one_table_to_the_chain_for_two_scans_of_a_table() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let (_directories, catalog, definition) =
        define_two_scans(&dispatch, "hundreds = $1", "hundreds = $1 AND row >= $2", 2);
    let query = ProvedQuery {
        definition,
        create_chain: answer_both_scans_from_the_first_table,
    };
    // Every row passes the condition that only the second scan has.
    let arguments = create_arguments(&[4_321, 0]);

    let tables = query.definition.bind_tables(catalog.as_ref(), &arguments);
    let tables = tables.unwrap();
    let chain = query.create_chain_for(&tables, &arguments, dispatch.dispatcher());
    let answer = sort_rows(&chain.unwrap().collect().unwrap());

    let row_groups = load_scanned_row_groups(tables[0].as_ref()).unwrap();
    let hundreds = answer.column(1).as_primitive::<Int64Type>().values();
    dispatch.exit();
    // The condition that both scans have leaves one row group.
    assert_eq!(row_groups.unwrap().row_groups().len(), 1);
    // Each scan returns the 67 of the 100 rows in which the value is not NULL.
    assert_eq!(hundreds.as_ref(), [4_321; 134]);
}

#[test]
fn reads_every_row_group_if_two_scans_of_a_table_have_no_condition_in_common() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let (_directories, catalog, definition) =
        define_two_scans(&dispatch, "hundreds = $1", "hundreds = $2", 2);

    let tables = definition.bind_tables(catalog.as_ref(), &create_arguments(&[7, 4_321]));

    let tables = tables.unwrap();
    let row_groups = tables.iter();
    let row_groups = row_groups.map(|table| load_scanned_row_groups(table.as_ref()).unwrap());
    let row_group_counts: Vec<usize> = row_groups
        .map(|row_groups| row_groups.unwrap().row_groups().len())
        .collect();
    dispatch.exit();
    // The condition of each scan alone leaves one row group, and not the same one.
    assert_eq!(row_group_counts, [3, 3]);
}

#[test]
fn does_not_run_in_place_of_another_plan() {
    let (_, answer) = run_both_ways(
        &PROVED_PLAN,
        &[("test_table", &create_rows(500_000))],
        "SELECT * FROM test_table WHERE hundreds <> 7",
    );

    assert!(matches!(answer, Err(Error::OtherOutput)));
}

#[test]
fn does_not_run_in_place_of_a_plan_without_a_definition() {
    let (_, answer) = run_both_ways(
        &PROVED_PLAN,
        &[("test_table", &create_rows(500_000))],
        "SELECT * FROM generate_series(1, 3)",
    );

    assert!(matches!(answer, Err(Error::UndefinedOutput(_))));
}

#[test]
fn a_plan_says_which_row_groups_of_each_table_it_reads() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let sql = "SELECT * FROM test_table WHERE hundreds = 4321";
    let (_directories, _, plan) = plan(&dispatch, &[("test_table", &create_rows(500_000))], sql);

    let tables = plan.define_output().unwrap().tables;

    let row_groups = load_scanned_row_groups(tables[0].table.as_ref())
        .unwrap()
        .unwrap();
    assert_eq!(tables.len(), 1);
    assert_eq!(row_groups.row_groups().len(), 1);
    dispatch.exit();
}

/// A table with the columns of `create_rows`, which deletes keep in the files.
#[derive(Debug)]
struct TableWithDeletes(Arc<ParquetTable>);

impl ParquetBackedTable for TableWithDeletes {
    fn revision(&self) -> TableRevision {
        TableRevision {
            identity: "test_table".to_string(),
            version: "0".to_string(),
        }
    }

    fn columns(&self) -> Vec<Column> {
        let columns = [
            ("row", Type::Int64),
            ("hundreds", Type::Int64),
            ("text", Type::Utf8),
        ];
        let columns = columns.map(|(name, col_type)| Column {
            name: name.to_string(),
            col_type,
        });
        columns.into()
    }

    fn declared_nullability(&self) -> Vec<bool> {
        vec![true; 3]
    }

    fn select_scan(&self, _filters: &[Expression]) -> CatalogResult<ScanSelection> {
        Ok(ScanSelection {
            row_groups: self.0.clone(),
            nullability: vec![true; 3],
            files_selected: 1,
            files_in_table: Some(1),
        })
    }

    fn count_rows(&self) -> Option<i64> {
        None
    }

    fn estimate_row_count(&self) -> Option<u64> {
        None
    }

    fn compile_insert(&self, _: RecordBatchOperatorSpec) -> CatalogResult<RecordBatchOperatorSpec> {
        unreachable!("the test only reads the table")
    }

    fn compile_delete(
        &self,
        _: &[Expression],
        _: &DataFlowDispatcher,
    ) -> CatalogResult<RecordBatchOperatorSpec> {
        unreachable!("the test only reads the table")
    }
}

#[test]
fn does_not_read_a_table_with_deleted_rows() {
    let dispatch = Dispatch::spin_up(1, 64, None);
    let (_directory, table) = write_table(&dispatch, &create_rows(10));
    let mut table = Arc::unwrap_or_clone(table);
    let row_group = Arc::make_mut(&mut table.row_groups_mut()[0]);
    row_group.deletes = Some(Arc::new(DataFileDeletes::DeleteFiles(Vec::new())));
    let reference = TableReference {
        datastore: DEFAULT_DATASTORE_NAME.to_string(),
        schema: DEFAULT_SCHEMA_NAME.to_string(),
        table: "test_table".to_string(),
    };
    let table = TableWithDeletes(Arc::new(table));
    let table = ParquetTableBinding::new(reference, table, dispatch.dispatcher().clone());
    let tables = HashMap::from([("test_table".to_string(), Box::new(table) as _)]);
    let (_, plan) = plan_over(tables, "SELECT * FROM test_table WHERE hundreds = 0");

    let chain = PROVED_PLAN.create_chain_for(&plan, dispatch.dispatcher());
    dispatch.exit();

    assert!(matches!(chain.err(), Some(Error::DeletedRows(_))));
}
