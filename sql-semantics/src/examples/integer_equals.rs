//! The definition the example operator is proved against.

use super::query_definition::QueryDefinition;
#[cfg(verus_only)]
use crate::pipeline::column_value::is_null_or;
#[cfg(verus_only)]
use crate::scan::parquet_table::can_be_scanned;
#[cfg(verus_only)]
use crate::sql::expression::{CompareType, Expression};
#[cfg(verus_only)]
use crate::sql::operator::filter;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// `WHERE column = constant`, over rows of `column_count` columns.
#[derive(Clone, Copy)]
pub struct IntegerEquals {
    pub column: usize,
    pub constant: i64,
    pub column_count: usize,
}

impl IntegerEquals {
    pub open spec fn conditions(&self) -> Seq<Expression> {
        seq![
            Expression::Compare {
                left: Box::new(Expression::Column(self.column as int)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Constant(Value::Integer(self.constant as int))),
            },
        ]
    }
}

impl QueryDefinition for IntegerEquals {
    open spec fn accepts(&self, row: Row) -> bool {
        row.len() == self.column_count && is_null_or::<i64>(row, self.column as int)
    }

    open spec fn accepts_types(&self, column_types: Seq<Type>) -> bool {
        &&& column_types.len() == self.column_count
        &&& self.column < column_types.len()
        &&& column_types[self.column as int] == Type::Int64
        &&& forall|column: int|
            0 <= column < column_types.len() ==> can_be_scanned(#[trigger] column_types[column])
    }

    open spec fn expected_output(&self, table: Rows) -> Rows {
        filter(table, self.conditions())
    }
}

} // verus!
