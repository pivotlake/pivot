//! Conditions that tell a scan which rows are not needed.

#[cfg(not(verus_only))]
use crate::pipeline::arrow_batch::convert_to_type;
use crate::pipeline::column_value::ColumnValue;
#[cfg(verus_only)]
use crate::pipeline::column_value::{has_scale, is_null_or};
use crate::sql::compare_type::CompareType;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(not(verus_only))]
use arrow_array::{ArrayRef, Scalar};
#[cfg(not(verus_only))]
use arrow_schema::Schema;
#[cfg(not(verus_only))]
use parquet_engine::PushedPredicate;
use vstd::prelude::*;

verus! {

/// `column <compare_type> value`, where `column` counts the columns that the scan reads.
#[verifier::external_body]
pub struct ScanCondition {
    #[cfg(not(verus_only))]
    column: usize,
    #[cfg(not(verus_only))]
    compare_type: CompareType,
    /// Has one row.
    #[cfg(not(verus_only))]
    value: ArrayRef,
}

impl ScanCondition {
    pub uninterp spec fn expression(&self) -> Expression;

    /// Whether the value in `row` has the type that it is compared with.
    pub uninterp spec fn can_compare(&self, row: Row) -> bool;

    #[verifier::external_body]
    pub fn new<'a, T: ColumnValue<'a>>(column: usize, compare_type: CompareType, value: T) -> (
    condition: Self)
        ensures
            condition.expression() == (Expression::Compare {
                left: Box::new(Expression::Column(column as int)),
                compare_type,
                right: Box::new(Expression::Constant(value.sql_value())),
            }),
            forall|row: Row| #[trigger]
                condition.can_compare(row) <==> {
                    &&& is_null_or::<T>(row, column as int)
                    &&& value.sql_value() matches Value::Decimal { scale, .. } ==> has_scale(
                        row,
                        column as int,
                        scale,
                    )
                },
    {
        trusted_body!(ScanCondition { column, compare_type, value: value.into_array() })
    }
}

pub open spec fn condition_expressions(conditions: Seq<ScanCondition>) -> Seq<Expression> {
    conditions.map_values(|condition: ScanCondition| condition.expression())
}

} // verus!
#[cfg(not(verus_only))]
impl ScanCondition {
    /// The condition for a scan that reads `columns` of a table with `schema`. `None` if the
    /// type of the column does not have the value, as the scan cannot compare the two then.
    pub(crate) fn into_predicate(
        self,
        columns: &[usize],
        schema: &Schema,
    ) -> Option<PushedPredicate> {
        let column = columns[self.column];
        let value = convert_to_type(&self.value, schema.field(column).data_type()).ok()?;
        // Converting to a type that is less exact changes the value.
        let converted_back = convert_to_type(&value, self.value.data_type()).ok()?;
        (converted_back == self.value).then(|| {
            PushedPredicate::on_column(column, self.compare_type.into(), Scalar::new(value))
        })
    }
}

#[cfg(not(verus_only))]
impl From<CompareType> for planner::expression::CompareType {
    fn from(compare_type: CompareType) -> Self {
        match compare_type {
            CompareType::Equal => Self::Equal,
            CompareType::NotEqual => Self::NotEqual,
            CompareType::Less => Self::Less,
            CompareType::Greater => Self::Greater,
            CompareType::LessEqual => Self::LessEqual,
            CompareType::GreaterEqual => Self::GreaterEqual,
        }
    }
}
