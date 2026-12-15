//! DELETE is a metadata operation. No row-producing scan enters the dataflow.

use std::fmt;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use dispatch::{DataFlowDispatcher, OneShotNullaryFactory, RecordBatchOperatorSpec};

use crate::catalog::BoundTable;
use crate::compile::Error;
use crate::expression::Expression;

#[derive(Debug)]
pub struct Delete {
    pub table: Box<dyn BoundTable>,
    pub conditions: Vec<Expression>,
}

impl fmt::Display for Delete {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let target = self.table.table_reference();
        write!(
            f,
            "Delete({}.{}.{}",
            target.datastore, target.schema, target.table
        )?;
        for (index, condition) in self.conditions.iter().enumerate() {
            let keyword = if index == 0 { "WHERE" } else { "AND" };
            write!(f, " {keyword} {condition}")?;
        }
        f.write_str(")")
    }
}

impl Delete {
    pub(crate) fn compile(
        &self,
        dispatcher: &DataFlowDispatcher,
    ) -> Result<RecordBatchOperatorSpec, Error> {
        let delete = self
            .table
            .prepare_delete(&self.conditions)
            .map_err(Error::Delete)?;
        let mut pending = Some(delete);
        let factories = (0..dispatcher.worker_count()).map(|_| {
            let pending = pending.take();
            OneShotNullaryFactory::new(move || {
                let delete = pending?;
                (delete.stage)();
                Some(
                    RecordBatch::try_from_iter([(
                        "Count",
                        Arc::new(Int64Array::from(vec![delete.rows])) as _,
                    )])
                    .expect("one column with the affected row count"),
                )
            })
        });
        Ok(RecordBatchOperatorSpec::from_nullary(dispatcher, factories))
    }
}
