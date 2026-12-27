//! How `group_by` calls the `GROUP BY` of dispatch.
//!
//! Verus does not read this file.

use crate::pipeline::arrow_batch::convert_to_type;
use crate::pipeline::group_by::GroupValues;
use crate::pipeline::group_by::keys::GroupKey;
use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal64Type, Decimal128Type};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use dispatch::{GroupLimit, RecordBatchOperatorSpec, UnaryResult};
use planner::types::physical_arrow_type;
use std::sync::Arc;

pub fn group_on_dispatch<Key: GroupKey, Values: GroupValues>(
    batches: RecordBatchOperatorSpec,
    key: Key,
    values: Values,
    limit: Option<GroupLimit>,
) -> RecordBatchOperatorSpec {
    let (key_columns, key_config) = key.into_dispatch();
    let columns = key_columns.iter().map(|key| key.column).collect();
    let key_types = key_columns
        .iter()
        .map(|key| physical_arrow_type(&key.column_type));
    let key_types: Arc<[DataType]> = key_types.collect();
    batches
        .group_by_aggregate::<Key::Extractor, Values::Values>(
            columns,
            values.into_dispatch(),
            limit,
            key_config,
        )
        .project(move || {
            let key_types = key_types.clone();
            move |groups: RecordBatch| restore_key_types(groups, &key_types)
        })
}

/// `GROUP BY` returns some keys as another type, like a day as an integer. This gives the first
/// columns of `groups` the types that the keys had.
fn restore_key_types(groups: RecordBatch, key_types: &[DataType]) -> UnaryResult<RecordBatch> {
    let mut columns = groups.columns().to_vec();
    for (column, key_type) in columns.iter_mut().zip(key_types) {
        *column = restore_key_type(column, key_type)?;
    }
    let fields = columns.iter().enumerate();
    let fields: Vec<Field> = fields
        .map(|(i, column)| Field::new(i.to_string(), column.data_type().clone(), true))
        .collect();
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

fn restore_key_type(column: &ArrayRef, key_type: &DataType) -> Result<ArrayRef, ArrowError> {
    // The digits of a decimal are right, but not the scale. A conversion would change the
    // digits as well.
    match key_type {
        DataType::Decimal64(precision, scale) => {
            let decimals = column.as_primitive::<Decimal64Type>().clone();
            Ok(Arc::new(
                decimals.with_precision_and_scale(*precision, *scale)?,
            ))
        }
        DataType::Decimal128(precision, scale) => {
            let decimals = column.as_primitive::<Decimal128Type>().clone();
            Ok(Arc::new(
                decimals.with_precision_and_scale(*precision, *scale)?,
            ))
        }
        _ => convert_to_type(column, key_type),
    }
}
