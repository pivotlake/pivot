//! Choose one output layout before any output group is encoded.

use super::{SortKeyOrderError, request_channel};
use crate::reading::compaction_scan;
use crate::types::table::unshredded_variant_fields;
use crate::writing::shredding::{self, FileShredding};
use crate::{ParquetTable, QueryRowGroupMetadata, RowSelection};
use arrow_schema::{DataType, Schema, SchemaRef};
use dispatch::{DataFlowDispatcher, Projection};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

const SHREDDING_SAMPLE_ROW_GROUPS: usize = 8;

pub(super) fn plan_compaction_shredding(
    dispatcher: &DataFlowDispatcher,
    table: &ParquetTable,
) -> Result<Arc<FileShredding>, SortKeyOrderError> {
    let schema = output_schema(table)?;
    let variant_columns: Vec<_> = schema
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(index, field)| crate::is_variant_field(field).then_some(index))
        .collect();
    let sample = if variant_columns.is_empty() || table.total_rows() == 0 {
        Vec::new()
    } else {
        sample_variants(dispatcher, table, &variant_columns)?
    };
    shredding::plan_shredding_from_sample(&schema, variant_columns, &sample)
        .map(Arc::new)
        .map_err(|error| SortKeyOrderError::PlanShredding(error.into()))
}

fn sample_variants(
    dispatcher: &DataFlowDispatcher,
    table: &ParquetTable,
    variant_columns: &[usize],
) -> Result<Vec<arrow_array::RecordBatch>, SortKeyOrderError> {
    let projection = Arc::new(Projection::columns(variant_columns.iter().copied()));
    let groups: Vec<_> = table
        .row_groups()
        .iter()
        .enumerate()
        .filter(|(_, group)| group.num_rows > 0)
        .collect();
    let count = SHREDDING_SAMPLE_ROW_GROUPS.min(groups.len());
    let selected: Vec<_> = (0..count)
        .map(|index| groups[index * groups.len() / count])
        .collect();

    // Apply the writer's sampling stride before decoding. Only sampled
    // documents need to be unshredded and copied out of the worker pool.
    let rows = selected
        .iter()
        .map(|(_, group)| group.num_rows as usize)
        .sum();
    let mut positions = shredding::sample_rows(rows).peekable();
    let outstanding = Arc::new(AtomicUsize::new(0));
    let (requests, source) = request_channel(dispatcher, count, &outstanding);
    let mut group_start = 0;
    for (index, group) in selected {
        let group_end = group_start + group.num_rows as usize;
        let mut indices = Vec::new();
        while let Some(position) = positions.next_if(|&position| position < group_end) {
            indices.push((position - group_start) as u32);
        }
        group_start = group_end;
        if indices.is_empty() {
            continue;
        }
        requests
            .try_send(QueryRowGroupMetadata::new(
                table,
                index,
                RowSelection::Indices(indices.into()),
                projection.clone(),
            ))
            .map_err(dispatch::UnaryError::from)?;
    }
    requests.close();
    let scan = compaction_scan(dispatcher, table, source, outstanding, false);
    Ok(crate::writing::unshred_batches_spec(scan).collect()?)
}

/// Two files can store the same variant path under incompatible physical
/// types. Merge their logical fields first, retaining nullability and IDs.
fn output_schema(table: &ParquetTable) -> Result<SchemaRef, SortKeyOrderError> {
    let mut schemas: Vec<_> = table
        .row_groups()
        .iter()
        .map(|group| &group.schema)
        .collect();
    schemas.dedup_by(|left, right| Arc::ptr_eq(left, right));
    let logical = schemas.into_iter().map(|schema| {
        let fields = schema
            .fields()
            .iter()
            .map(|field| {
                if crate::is_variant_field(field) {
                    Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_data_type(DataType::Struct(unshredded_variant_fields())),
                    )
                } else {
                    field.clone()
                }
            })
            .collect::<Vec<_>>();
        Schema::new_with_metadata(fields, schema.metadata().clone())
    });
    Schema::try_merge(logical)
        .map(Arc::new)
        .map_err(SortKeyOrderError::IncompatibleSchemas)
}
