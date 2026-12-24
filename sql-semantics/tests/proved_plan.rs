//! Runs a proved chain in place of the plan that pivot made for a query.

mod common;

use arrow_array::RecordBatch;
use common::{create_rows, sort_rows, write_table};
use dispatch::{DataFlowDispatcher, Dispatch, Projection, RecordBatchOperatorSpec};
use parquet_engine::{ParquetTable, table_input};
use planner::catalog::{
    BoundTable, CatalogTransaction, Column, DynamicScanPredicate, Result as CatalogResult,
    TableReference, TableRevision,
};
use planner::types::Type;
use planner::{DEFAULT_DATASTORE_NAME, DEFAULT_SCHEMA_NAME, Planner};
use sql_semantics::examples::answer_plan::PROVED_PLAN;
use sql_semantics::parquet_scan::ParquetScan;
use sql_semantics::proved_plan::Error;
use std::sync::Arc;

/// The only table of a catalog.
#[derive(Clone, Debug)]
struct TestTable(Arc<ParquetTable>);

impl BoundTable for TestTable {
    fn table_reference(&self) -> TableReference {
        TableReference {
            datastore: DEFAULT_DATASTORE_NAME.to_string(),
            schema: DEFAULT_SCHEMA_NAME.to_string(),
            table: "test_table".to_string(),
        }
    }

    fn table_revision(&self) -> TableRevision {
        TableRevision {
            identity: "test_table".to_string(),
            version: "0".to_string(),
        }
    }

    fn compile_scan(
        &self,
        dispatcher: &DataFlowDispatcher,
        projection: Projection,
        _dynamic_filters: Vec<DynamicScanPredicate>,
        emit_row_group_metadata: bool,
    ) -> CatalogResult<RecordBatchOperatorSpec> {
        Ok(table_input(
            dispatcher,
            &self.0,
            projection,
            emit_row_group_metadata,
        ))
    }

    fn columns(&self) -> Vec<Column> {
        let columns = [
            ("row", Type::Int64),
            ("hundreds", Type::Int64),
            ("text", Type::Utf8),
        ];
        columns
            .map(|(name, col_type)| Column {
                name: name.to_string(),
                col_type,
            })
            .to_vec()
    }

    fn clone_box(&self) -> Box<dyn BoundTable> {
        Box::new(self.clone())
    }
}

impl CatalogTransaction for TestTable {
    fn does_schema_exist(&self, _datastore: &str, schema: &str) -> CatalogResult<bool> {
        Ok(schema == DEFAULT_SCHEMA_NAME)
    }

    fn bind_table(
        &self,
        _reference: &TableReference,
    ) -> CatalogResult<Option<Box<dyn BoundTable>>> {
        Ok(Some(self.clone_box()))
    }

    fn table_revision(&self, _reference: &TableReference) -> CatalogResult<Option<TableRevision>> {
        Ok(Some(BoundTable::table_revision(self)))
    }
}

/// Runs `sql` with the plan of pivot, and with the proved chain in its place.
fn run_both_ways(sql: &str) -> (Vec<RecordBatch>, Result<Vec<RecordBatch>, Error>) {
    let dispatch = Dispatch::spin_up(4, 256, None);
    let (_directory, table) = write_table(&dispatch, &create_rows(500_000));
    let transaction = Arc::new(TestTable(table.clone()));
    let datastore = DEFAULT_DATASTORE_NAME.to_string();
    let mut planner = Planner::from_datastore_names(vec![datastore.clone()], datastore).unwrap();
    let plan = planner.plan(sql, transaction.clone()).unwrap();

    let compiled = plan.compile(dispatch.dispatcher(), transaction.as_ref());
    let expected = compiled.unwrap().collect().unwrap();
    let scan = ParquetScan::new(dispatch.dispatcher(), table).unwrap();
    let answer = PROVED_PLAN.replace(&plan, &scan);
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
