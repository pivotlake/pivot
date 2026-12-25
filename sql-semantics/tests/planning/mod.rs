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
use std::sync::Arc;
use tempfile::TempDir;

/// A catalog that has the same table under every name.
#[derive(Debug)]
pub struct TestCatalog(Box<dyn BoundTable>);

impl CatalogTransaction for TestCatalog {
    fn does_schema_exist(&self, _datastore: &str, schema: &str) -> CatalogResult<bool> {
        Ok(schema == DEFAULT_SCHEMA_NAME)
    }

    fn bind_table(
        &self,
        _reference: &TableReference,
    ) -> CatalogResult<Option<Box<dyn BoundTable>>> {
        Ok(Some(self.0.clone_box()))
    }

    fn table_revision(&self, _reference: &TableReference) -> CatalogResult<Option<TableRevision>> {
        Ok(Some(self.0.table_revision()))
    }
}

/// Plans `sql` over a file with `rows`.
pub fn plan(dispatch: &Dispatch, rows: &RecordBatch, sql: &str) -> (TempDir, TestCatalog, Plan) {
    let (directory, _) = write_table(dispatch, rows);
    let location = directory.path().join("data.parquet");
    let table = bind_read_parquet(
        dispatch.dispatcher(),
        &AmbientExternalStoreFactory,
        location.to_str().unwrap(),
    );
    let table = table.unwrap();
    let datastore = DEFAULT_DATASTORE_NAME.to_string();
    let mut planner = Planner::from_datastore_names(vec![datastore.clone()], datastore).unwrap();
    let transaction = Arc::new(TestCatalog(table.clone_box()));
    let plan = planner.plan(sql, transaction).unwrap();
    (directory, TestCatalog(table), plan)
}

/// Runs `sql` over `rows` with the plan of pivot, and with the proved chain in its place.
pub fn run_both_ways(
    proved_plan: &ProvedPlan,
    rows: &RecordBatch,
    sql: &str,
) -> (Vec<RecordBatch>, Result<Vec<RecordBatch>, Error>) {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let (_directory, catalog, plan) = plan(&dispatch, rows, sql);

    let compiled = plan.compile(dispatch.dispatcher(), &catalog);
    let expected = compiled.unwrap().collect().unwrap();
    let answer = proved_plan.create_chain_for(&plan, dispatch.dispatcher());
    let answer = answer.map(|chain| chain.collect().unwrap());
    dispatch.exit();
    (expected, answer)
}
