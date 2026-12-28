//! Runs a proved chain in place of the plan that pivot made for a query.

mod common;
mod planning;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, Scalar};
use common::{create_rows, sort_rows, write_table};
use dispatch::{DataFlowDispatcher, Dispatch, RecordBatchOperatorSpec};
use parquet_engine::{
    DataFileDeletes, ParquetBackedTable, ParquetTable, ParquetTableBinding, ScanSelection,
    load_scanned_row_groups,
};
use planner::catalog::{Column, Result as CatalogResult, TableReference, TableRevision};
use planner::expression::Expression;
use planner::types::Type;
use planner::{DEFAULT_DATASTORE_NAME, DEFAULT_SCHEMA_NAME};
use planning::{TestCatalog, create_planner, plan, plan_over, run_both_ways, write_tables};
use sql_semantics::examples::answer_plan::{PROVED_PLAN, PROVED_SCAN};
use sql_semantics::proved_plan::{Error, ProvedQuery};
use std::collections::HashMap;
use std::sync::Arc;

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
