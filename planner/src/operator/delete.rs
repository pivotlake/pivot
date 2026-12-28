//! [`Delete`]: `DELETE FROM table [WHERE ...]`.

use std::fmt;

use dispatch::{DataFlowDispatcher, RecordBatchOperatorSpec};

use crate::catalog::BoundTable;
use crate::compile::Error;
use crate::expression::Expression;

/// A DELETE. No rows reach it: the table decides from the conditions what
/// it removes.
#[derive(Debug)]
pub struct Delete {
    pub table: Box<dyn BoundTable>,
    /// What the statement requires of a row it removes, implicitly ANDed and
    /// over the table's own columns. Together they are true of exactly the
    /// rows the WHERE clause selects, so none means every row.
    pub conditions: Vec<Expression>,
}

impl fmt::Display for Delete {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let conditions: Vec<String> = self.conditions.iter().map(ToString::to_string).collect();
        write!(f, "Delete({})", conditions.join(" AND "))
    }
}

impl Delete {
    pub(crate) fn compile(
        &self,
        dispatcher: &DataFlowDispatcher,
    ) -> Result<RecordBatchOperatorSpec, Error> {
        self.table
            .compile_delete(&self.conditions, dispatcher)
            .map_err(Error::Delete)
    }
}
