//! The definition the example operator is proved against.

#[cfg(verus_only)]
use crate::batch::is_integer_or_null;
#[cfg(verus_only)]
use crate::expression::{CompareType, Expression};
#[cfg(verus_only)]
use crate::operator::filter;
#[cfg(verus_only)]
use crate::value::{Row, Rows, Value};
use crate::verified_query::QueryDefinition;
use vstd::prelude::*;

verus! {

/// `WHERE column = constant`, over rows of `column_count` columns.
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
        row.len() == self.column_count && is_integer_or_null(row, self.column as int)
    }

    open spec fn expected_output(&self, table: Rows) -> Rows {
        filter(table, self.conditions())
    }
}

} // verus!
