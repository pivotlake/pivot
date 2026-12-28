//! Tables of which only the columns can be seen.

use crate::catalog::{
    BoundTable, CatalogTransaction, Column, DynamicScanPredicate, Error, Result, TableReference,
    TableRevision,
};
use dispatch::{DataFlowDispatcher, Projection, RecordBatchOperatorSpec};
use std::sync::Arc;

/// Finds the tables of `transaction`, but tells the planner nothing about their rows.
#[derive(Debug)]
pub(crate) struct ColumnsOnly {
    pub(crate) transaction: Arc<dyn CatalogTransaction>,
}

impl CatalogTransaction for ColumnsOnly {
    fn does_schema_exist(&self, datastore: &str, schema: &str) -> Result<bool> {
        self.transaction.does_schema_exist(datastore, schema)
    }

    fn bind_table(&self, reference: &TableReference) -> Result<Option<Box<dyn BoundTable>>> {
        let table = self.transaction.bind_table(reference)?;
        Ok(table.map(|table| Box::new(TableColumns(table)) as Box<dyn BoundTable>))
    }

    fn bind_read_parquet(&self, location: &str) -> Result<Box<dyn BoundTable>> {
        self.transaction.bind_read_parquet(location)
    }

    fn table_revision(&self, reference: &TableReference) -> Result<Option<TableRevision>> {
        self.transaction.table_revision(reference)
    }
}

#[derive(Debug)]
struct TableColumns(Box<dyn BoundTable>);

impl BoundTable for TableColumns {
    fn table_reference(&self) -> TableReference {
        self.0.table_reference()
    }

    fn table_revision(&self) -> TableRevision {
        self.0.table_revision()
    }

    fn compile_scan(
        &self,
        _dispatcher: &DataFlowDispatcher,
        _projection: Projection,
        _dynamic_filters: Vec<DynamicScanPredicate>,
        _emit_row_group_metadata: bool,
    ) -> Result<RecordBatchOperatorSpec> {
        Err(Error::Other(
            "a plan that only knows the columns of its tables cannot read them".into(),
        ))
    }

    fn columns(&self) -> Vec<Column> {
        self.0.columns()
    }

    /// DuckDB forgets the type of a parameter in a filter that it moves into a scan, and could
    /// then take the parameter for NULL.
    fn supports_filter_pushdown(&self) -> bool {
        false
    }

    fn clone_box(&self) -> Box<dyn BoundTable> {
        Box::new(TableColumns(self.0.clone_box()))
    }
}
