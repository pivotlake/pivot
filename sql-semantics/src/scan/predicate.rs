//! Conditions that tell a scan which rows are not needed.
//!
//! A scan only leaves out rows where it can tell without looking at each of them, so an operator
//! after it still has to check the rows.

#[cfg(not(verus_only))]
use crate::pipeline::arrow_batch::convert_to_type;
#[cfg(verus_only)]
use crate::pipeline::column_type::is_null_or_value;
use crate::pipeline::column_value::ColumnValue;
#[cfg(verus_only)]
use crate::pipeline::column_value::{has_scale, is_null_or};
#[cfg(verus_only)]
use crate::scan::parquet_table::Table;
use crate::sql::compare_type::CompareType;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(not(verus_only))]
use arrow_array::Scalar;
#[cfg(verus_only)]
use parquet_engine::equality_predicates;
use parquet_engine::{ParquetTable, PushedPredicate, ScanEqualityPredicate};
use vstd::prelude::*;

verus! {

/// What proofs know about a predicate of a scan.
pub trait ScanPredicate {
    /// The condition on a row of the table.
    spec fn condition(&self) -> Expression;
}

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExPushedPredicate(PushedPredicate);

impl ScanPredicate for PushedPredicate {
    uninterp spec fn condition(&self) -> Expression;
}

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExScanEqualityPredicate(ScanEqualityPredicate);

impl ScanPredicate for ScanEqualityPredicate {
    uninterp spec fn condition(&self) -> Expression;
}

pub open spec fn conditions_of<P: ScanPredicate>(predicates: Seq<P>) -> Seq<Expression> {
    predicates.map_values(|predicate: P| predicate.condition())
}

/// `column <compare_type> value`, for a scan of `table`. None if the type of the column does not
/// have the value, as the scan cannot compare the two then.
#[verifier::external_body]
pub fn create_predicate<'a, T: ColumnValue<'a>>(
    table: &ParquetTable,
    column: usize,
    compare_type: CompareType,
    value: T,
) -> (predicate: Option<PushedPredicate>)
    requires
        column < table.column_types().len(),
        forall|row: Row| #[trigger]
            is_null_or_value(row, column as int, table.column_types()[column as int]) ==> {
                &&& is_null_or::<T>(row, column as int)
                &&& value.sql_value() matches Value::Decimal { scale, .. } ==> has_scale(
                    row,
                    column as int,
                    scale,
                )
            },
    ensures
        predicate matches Some(predicate) ==> predicate.condition() == (Expression::Compare {
            left: Box::new(Expression::Column(column as int)),
            compare_type,
            right: Box::new(Expression::Constant(value.sql_value())),
        }),
{
    trusted_body!({
        let value = value.into_array();
        let column_type = table.schema().field(column).data_type();
        let converted = convert_to_type(&value, column_type).ok()?;
        // Converting to a type that is less exact changes the value.
        let converted_back = convert_to_type(&converted, value.data_type()).ok()?;
        (converted_back == value).then(|| {
            PushedPredicate::on_column(column, compare_type.into(), Scalar::new(converted))
        })
    })
}

/// Those of `predicates` that a scan can also look up in the dictionary of a column.
pub assume_specification[ equality_predicates ](predicates: &[PushedPredicate]) -> (equal: Vec<
    ScanEqualityPredicate,
>)
    ensures
        forall|i: int|
            0 <= i < equal.len() ==> conditions_of(predicates@).contains(
                (#[trigger] equal[i]).condition(),
            ),
;

} // verus!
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
