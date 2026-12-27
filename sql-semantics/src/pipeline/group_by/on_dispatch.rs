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
use dispatch::{
    AggregationKind, AggregationSlot, GroupLimit, RecordBatchOperatorSpec, UnaryResult,
};
use std::sync::Arc;

/// A column that `GROUP BY` reads as `data_type`. The proof is about its values, and not about
/// how many bits it uses for them.
#[derive(Clone)]
pub struct ReadColumn {
    pub column: usize,
    pub data_type: DataType,
}

/// What a function reads.
#[derive(Clone)]
pub enum SlotInput {
    Nothing,
    /// Only which rows of this column are NULL.
    Validity(usize),
    Values(ReadColumn),
    /// The values of a type that the function cannot read, converted to one that it can.
    Converted(ReadColumn, DataType),
}

pub struct SlotOnDispatch {
    pub kind: AggregationKind,
    pub read: SlotInput,
    pub output_type: DataType,
}

pub fn group_on_dispatch<Key: GroupKey, Values: GroupValues>(
    batches: RecordBatchOperatorSpec,
    key: Key,
    values: Values,
    limit: Option<GroupLimit>,
) -> RecordBatchOperatorSpec {
    let (keys, key_config) = key.into_dispatch();
    let key_types: Arc<[DataType]> = keys.iter().map(|key| key.data_type.clone()).collect();
    let mut reads: Vec<SlotInput> = keys.into_iter().map(SlotInput::Values).collect();
    let mut slots = Vec::new();
    for slot in values.into_dispatch() {
        let column = match slot.read {
            // The function ignores which column it is given.
            SlotInput::Nothing => 0,
            read => {
                reads.push(read);
                reads.len() - 1
            }
        };
        slots.push(AggregationSlot::new(slot.kind, column, slot.output_type));
    }
    let reads: Arc<[SlotInput]> = reads.into();
    batches
        .project(move || {
            let reads = reads.clone();
            move |batch: RecordBatch| read_columns(&batch, &reads)
        })
        .group_by_aggregate::<Key::Extractor, Values::Values>(
            (0..key_types.len()).collect(),
            slots,
            limit,
            key_config,
        )
        .project(move || {
            let key_types = key_types.clone();
            move |groups: RecordBatch| restore_key_types(groups, &key_types)
        })
}

/// What each of `reads` reads, in that order.
fn read_columns(batch: &RecordBatch, reads: &[SlotInput]) -> UnaryResult<RecordBatch> {
    let columns = reads.iter().map(|read| match read {
        SlotInput::Nothing => unreachable!("there is no column for what reads nothing"),
        SlotInput::Validity(column) => Ok(batch.column(*column).clone()),
        SlotInput::Values(ReadColumn { column, data_type }) => {
            convert_to_type(batch.column(*column), data_type)
        }
        SlotInput::Converted(ReadColumn { column, data_type }, read_type) => {
            // The column can count in other units than `data_type` does.
            let values = convert_to_type(batch.column(*column), data_type)?;
            convert_to_type(&values, read_type)
        }
    });
    create_batch(columns.collect::<Result<_, _>>()?)
}

/// Some keys are kept as another type, like a day as an integer. This gives the first columns
/// of `groups` their own types again.
fn restore_key_types(groups: RecordBatch, key_types: &[DataType]) -> UnaryResult<RecordBatch> {
    let mut columns = groups.columns().to_vec();
    for (column, key_type) in columns.iter_mut().zip(key_types) {
        *column = restore_key_type(column, key_type)?;
    }
    create_batch(columns)
}

fn restore_key_type(column: &ArrayRef, key_type: &DataType) -> Result<ArrayRef, ArrowError> {
    // The digits of a decimal are right, but not the scale. A conversion would change the
    // digits as well.
    match key_type {
        DataType::Decimal64(digits, scale) => {
            let decimals = column.as_primitive::<Decimal64Type>().clone();
            Ok(Arc::new(
                decimals.with_precision_and_scale(*digits, *scale)?,
            ))
        }
        DataType::Decimal128(digits, scale) => {
            let decimals = column.as_primitive::<Decimal128Type>().clone();
            Ok(Arc::new(
                decimals.with_precision_and_scale(*digits, *scale)?,
            ))
        }
        _ => convert_to_type(column, key_type),
    }
}

fn create_batch(columns: Vec<ArrayRef>) -> UnaryResult<RecordBatch> {
    let fields = columns.iter().enumerate();
    let fields: Vec<Field> = fields
        .map(|(i, column)| Field::new(i.to_string(), column.data_type().clone(), true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let batch: Result<_, ArrowError> = RecordBatch::try_new(schema, columns);
    Ok(batch?)
}
