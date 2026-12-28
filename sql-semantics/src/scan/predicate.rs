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
use crate::pipeline::extract::{cast_of, read_extract};
#[cfg(verus_only)]
use crate::scan::parquet_table::{Table, can_be_scanned};
use crate::sql::compare_type::CompareType;
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::value::{Row, Value};
#[cfg(not(verus_only))]
use arrow_array::{ArrayRef, Scalar};
#[cfg(not(verus_only))]
use arrow_schema::DataType;
use dispatch::VariantExtract;
#[cfg(verus_only)]
use parquet_engine::equality_predicates;
use parquet_engine::{ParquetTable, PushedPredicate, ScanEqualityPredicate};
#[cfg(verus_only)]
use planner::types::Type;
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
        can_be_scanned(table.column_types()[column as int]),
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
        let column_type = table.schema().field(column).data_type();
        let value = convert_exactly(value, column_type)?;
        Some(PushedPredicate::on_column(column, compare_type.into(), value))
    })
}

/// The value that `extract` reads out of the variant in `column`, compared with `value`. None if
/// the type that the extract casts to does not have `value`.
#[verifier::external_body]
pub fn create_predicate_on_extract<'a, T: ColumnValue<'a>>(
    column: usize,
    extract: &VariantExtract,
    compare_type: CompareType,
    value: T,
) -> (predicate: Option<PushedPredicate>)
    requires
        extract.path.len() > 0,
        cast_of(*extract) matches Some(as_type) && as_type != Type::Variant && forall|row: Row|
            #[trigger]
            is_null_or_value(row, 0, as_type) ==> {
                &&& is_null_or::<T>(row, 0)
                &&& value.sql_value() matches Value::Decimal { scale, .. } ==> has_scale(
                    row,
                    0,
                    scale,
                )
            },
    ensures
        predicate matches Some(predicate) ==> predicate.condition() == (Expression::Compare {
            left: Box::new(read_extract(Expression::Column(column as int), *extract)),
            compare_type,
            right: Box::new(Expression::Constant(value.sql_value())),
        }),
{
    trusted_body!({
        let as_type = extract.as_type.as_ref().expect("the extract has a type");
        let value = convert_exactly(value, as_type)?;
        Some(PushedPredicate::on_extract(column, extract, compare_type.into(), value))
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

/// `value` as a `data_type`, or `None` if that does not have it.
#[cfg(not(verus_only))]
fn convert_exactly<'a, T: ColumnValue<'a>>(
    value: T,
    data_type: &DataType,
) -> Option<Scalar<ArrayRef>> {
    let value = value.into_array();
    let converted = convert_to_type(&value, data_type).ok()?;
    // Converting to a type that is less exact changes the value.
    let converted_back = convert_to_type(&converted, value.data_type()).ok()?;
    (converted_back == value).then(|| Scalar::new(converted))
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
