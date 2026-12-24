//! The definition the example operator is proved against.

use crate::batch::is_integer_or_null;
use crate::expression::{CompareType, Expression};
use crate::operator::filter;
use crate::value::{Row, Rows, Value};
use crate::verified_operator::OperatorDefinition;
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

impl OperatorDefinition for IntegerEquals {
    open spec fn accepts(&self, row: Row) -> bool {
        row.len() == self.column_count && is_integer_or_null(row, self.column as int)
    }

    open spec fn expected_output(&self, input: Rows) -> Rows {
        filter(input, self.conditions())
    }

    proof fn output_of_parts_adds_up(&self, first: Rows, second: Rows) {
        broadcast use vstd::multiset::group_multiset_axioms;

        assert(self.expected_output(first.add(second)) =~= self.expected_output(first).add(
            self.expected_output(second),
        ));
    }
}

} // verus!
