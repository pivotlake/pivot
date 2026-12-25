//! Runs a proved chain in place of the plan that pivot made for a query.

mod common;

use arrow_array::RecordBatch;
use common::{create_rows, sort_rows, write_table};
use dispatch::Dispatch;
use object_storage::AmbientExternalStoreFactory;
use parquet_engine::{bind_read_parquet, load_scanned_row_groups};
use planner::catalog::{
    BoundTable, CatalogTransaction, Result as CatalogResult, TableReference, TableRevision,
};
use planner::{DEFAULT_DATASTORE_NAME, DEFAULT_SCHEMA_NAME, Plan, Planner};
use sql_semantics::examples::answer_plan::PROVED_PLAN;
use sql_semantics::proved_plan::Error;
use std::sync::Arc;
use tempfile::TempDir;

/// A catalog that has the same table under every name.
#[derive(Debug)]
struct TestCatalog(Box<dyn BoundTable>);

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

/// Plans `sql` over a file with `create_rows(500_000)`.
fn plan(dispatch: &Dispatch, sql: &str) -> (TempDir, TestCatalog, Plan) {
    let (directory, _) = write_table(dispatch, &create_rows(500_000));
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

/// Runs `sql` with the plan of pivot, and with the proved chain in its place.
fn run_both_ways(sql: &str) -> (Vec<RecordBatch>, Result<Vec<RecordBatch>, Error>) {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let (_directory, catalog, plan) = plan(&dispatch, sql);

    let compiled = plan.compile(dispatch.dispatcher(), &catalog);
    let expected = compiled.unwrap().collect().unwrap();
    let answer = PROVED_PLAN.create_chain_for(&plan, dispatch.dispatcher());
    let answer = answer.map(|chain| chain.collect().unwrap());
    dispatch.exit();
    (expected, answer)
}

#[test]
fn returns_the_rows_of_the_plan_for_any_constant() {
    for constant in [7, 4_321] {
        let sql = format!("SELECT * FROM test_table WHERE hundreds = {constant}");

        let (expected, answer) = run_both_ways(&sql);

        let expected = sort_rows(&expected);
        assert!(expected.num_rows() > 0);
        assert_eq!(sort_rows(&answer.unwrap()), expected);
    }
}

#[test]
fn does_not_run_in_place_of_another_plan() {
    let (_, answer) = run_both_ways("SELECT * FROM test_table WHERE hundreds <> 7");

    assert!(matches!(answer, Err(Error::OtherOutput)));
}

#[test]
fn does_not_run_in_place_of_a_plan_without_a_definition() {
    let (_, answer) = run_both_ways("SELECT * FROM test_table WHERE hundreds = 7 LIMIT 1");

    assert!(matches!(answer, Err(Error::UndefinedOutput(_))));
}

#[test]
fn a_plan_says_which_row_groups_of_each_table_it_reads() {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let sql = "SELECT * FROM test_table WHERE hundreds = 4321";
    let (_directory, _, plan) = plan(&dispatch, sql);

    let tables = plan.define_output().unwrap().tables;

    let row_groups = load_scanned_row_groups(tables[0].as_ref())
        .unwrap()
        .unwrap();
    assert_eq!(tables.len(), 1);
    assert_eq!(row_groups.row_groups().len(), 1);
    dispatch.exit();
}
