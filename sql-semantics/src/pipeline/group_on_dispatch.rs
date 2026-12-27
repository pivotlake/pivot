//! How `group_by` calls the `GROUP BY` of dispatch.
//!
//! Verus does not read this file.

use crate::pipeline::arrow_batch::convert_to_type;
use crate::pipeline::group_by::{GroupKey, GroupValues};
use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use dispatch::{AggregationKind, AggregationSlot, RecordBatchOperatorSpec, UnaryResult};
use std::sync::Arc;

/// A column that `GROUP BY` reads as `data_type`. The proof is about its values, and not about
/// how many bits it uses for them.
#[derive(Clone)]
pub struct ReadColumn {
    pub column: usize,
    pub data_type: DataType,
}

pub struct SlotOnDispatch {
    pub kind: AggregationKind,
    /// `None` if the function reads no column.
    pub read: Option<ReadColumn>,
    pub output_type: DataType,
}

pub fn group_on_dispatch<Key: GroupKey, Values: GroupValues>(
    batches: RecordBatchOperatorSpec,
    key: Key,
    values: Values,
) -> RecordBatchOperatorSpec {
    let (mut reads, key_config) = key.into_dispatch();
    let key_columns = (0..reads.len()).collect();
    let mut slots = Vec::new();
    for slot in values.into_dispatch() {
        // A function that reads no column ignores which one it is given.
        slots.push(AggregationSlot::new(
            slot.kind,
            slot.read.as_ref().map_or(0, |_| reads.len()),
            slot.output_type,
        ));
        reads.extend(slot.read);
    }
    let reads: Arc<[ReadColumn]> = reads.into();
    batches
        .project(move || {
            let reads = reads.clone();
            move |batch: RecordBatch| read_columns(&batch, &reads)
        })
        .group_by_aggregate::<Key::Extractor, Values::Values>(key_columns, slots, None, key_config)
}

/// The columns of `reads`, in that order.
fn read_columns(batch: &RecordBatch, reads: &[ReadColumn]) -> UnaryResult<RecordBatch> {
    let schema = batch.schema_ref();
    let mut fields: Vec<Field> = Vec::with_capacity(reads.len());
    let mut columns = Vec::with_capacity(reads.len());
    for ReadColumn { column, data_type } in reads {
        let field = schema.field(*column).clone();
        fields.push(field.with_data_type(data_type.clone()));
        columns.push(convert_to_type(batch.column(*column), data_type)?);
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}
