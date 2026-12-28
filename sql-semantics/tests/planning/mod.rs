//! Plans queries over a Parquet file, and runs proved chains in place of the plans.

use crate::common::write_table;
use arrow_array::RecordBatch;
use dispatch::Dispatch;
use object_storage::AmbientExternalStoreFactory;
use parquet_engine::bind_read_parquet;
use planner::catalog::{
    BoundTable, CatalogTransaction, Result as CatalogResult, TableReference, TableRevision,
};
use planner::{DEFAULT_DATASTORE_NAME, DEFAULT_SCHEMA_NAME, Plan, Planner};
use sql_semantics::proved_plan::{Error, ProvedPlan};
use std::collections::HashMap;
use std::sync::Arc;
use tempfile::TempDir;

/// The tables of a test, by name.
#[derive(Debug)]
pub struct TestCatalog(pub HashMap<String, Box<dyn BoundTable>>);

impl CatalogTransaction for TestCatalog {
    fn does_schema_exist(&self, _datastore: &str, schema: &str) -> CatalogResult<bool> {
        Ok(schema == DEFAULT_SCHEMA_NAME)
    }

    fn bind_table(&self, reference: &TableReference) -> CatalogResult<Option<Box<dyn BoundTable>>> {
        let table = self.0.get(&reference.table);
        Ok(table.map(|table| table.clone_box()))
    }

    fn table_revision(&self, reference: &TableReference) -> CatalogResult<Option<TableRevision>> {
        let table = self.0.get(&reference.table);
        Ok(table.map(|table| table.table_revision()))
    }
}

/// Plans `sql` over a file for each table, which is given by its name and rows.
pub fn plan(
    dispatch: &Dispatch,
    tables: &[(&str, &RecordBatch)],
    sql: &str,
) -> (Vec<TempDir>, Arc<TestCatalog>, Plan) {
    let (directories, tables) = write_tables(dispatch, tables);
    let (catalog, plan) = plan_over(tables, sql);
    (directories, catalog, plan)
}

/// Writes a file for each table, which is given by its name and rows.
pub fn write_tables(
    dispatch: &Dispatch,
    tables: &[(&str, &RecordBatch)],
) -> (Vec<TempDir>, HashMap<String, Box<dyn BoundTable>>) {
    let mut directories = Vec::new();
    let mut bound_tables = HashMap::new();
    for (name, rows) in tables {
        let (directory, _) = write_table(dispatch, rows);
        let location = directory.path().join("data.parquet");
        let table = bind_read_parquet(
            dispatch.dispatcher(),
            &AmbientExternalStoreFactory,
            location.to_str().unwrap(),
        );
        bound_tables.insert(name.to_string(), table.unwrap());
        directories.push(directory);
    }
    (directories, bound_tables)
}

pub fn create_planner() -> Planner {
    let datastore = DEFAULT_DATASTORE_NAME.to_string();
    Planner::from_datastore_names(vec![datastore.clone()], datastore).unwrap()
}

/// Plans `sql` over `tables`, which are given by their names.
pub fn plan_over(
    tables: HashMap<String, Box<dyn BoundTable>>,
    sql: &str,
) -> (Arc<TestCatalog>, Plan) {
    let catalog = Arc::new(TestCatalog(tables));
    let plan = create_planner().plan(sql, catalog.clone()).unwrap();
    (catalog, plan)
}

/// Runs `sql` over `tables` with the plan of pivot, and with the proved chain in its place.
#[allow(dead_code, reason = "not every test file uses it")]
pub fn run_both_ways(
    proved_plan: &ProvedPlan,
    tables: &[(&str, &RecordBatch)],
    sql: &str,
) -> (Vec<RecordBatch>, Result<Vec<RecordBatch>, Error>) {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let (_directories, catalog, plan) = plan(&dispatch, tables, sql);

    let compiled = plan.compile(dispatch.dispatcher(), catalog.as_ref());
    let expected = compiled.unwrap().collect().unwrap();
    let answer = proved_plan.create_chain_for(&plan, dispatch.dispatcher());
    let answer = answer.map(|chain| chain.collect().unwrap());
    dispatch.exit();
    (expected, answer)
}
