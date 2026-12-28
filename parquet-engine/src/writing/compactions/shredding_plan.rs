//! Choose one output layout before any output group is encoded.

use super::{SortKeyOrderError, scan::request_channel};
use crate::reading::compaction_scan;
use crate::types::table::unshredded_variant_fields;
use crate::writing::shredding::{self, FileShredding};
use crate::{ParquetTable, QueryRowGroupMetadata, RowSelection};
use arrow_schema::{DataType, Schema, SchemaRef};
use dispatch::{DataFlowDispatcher, Projection};
use std::sync::{Arc, OnceLock};

const SHREDDING_SAMPLE_ROW_GROUPS: usize = 8;

/// All output files use the same variant layout. The merge can run while
/// sampling chooses that layout. Encoding waits for the result.
pub(super) struct OutputLayout {
    /// The output's columns, each variant column still as it is declared.
    pub(super) declared_schema: SchemaRef,
    /// Number of rows in each full output row group.
    pub(super) row_group_rows: usize,
    /// Top-level column indices to read from the input for layout planning.
    variant_columns: Vec<usize>,
    planned: OnceLock<Arc<FileShredding>>,
}

impl OutputLayout {
    /// Resolve the schema immediately when there are no variants to sample.
    pub(super) fn start(
        table: &ParquetTable,
        columns: &crate::TableColumns,
        row_group_rows: usize,
    ) -> Result<Arc<Self>, SortKeyOrderError> {
        let declared_schema = match columns.resolution() {
            crate::ColumnResolution::ByName => output_schema(table)?,
            // Iceberg inputs are already reconciled to the declared order by
            // the footer reader. Stamp the current IDs even on adopted files.
            // Pivotlake declares every column optional.
            crate::ColumnResolution::ByFieldId(ids) => {
                super::super::write_schema(columns.columns(), &vec![true; ids.len()], Some(ids))
            }
        };
        let variant_columns: Vec<_> = declared_schema
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(index, field)| crate::is_variant_field(field).then_some(index))
            .collect();
        let layout = Self {
            declared_schema,
            row_group_rows,
            variant_columns,
            planned: OnceLock::new(),
        };
        if layout.variant_columns.is_empty() || table.total_rows() == 0 {
            layout.plan_from_sample(&[])?;
        }
        Ok(Arc::new(layout))
    }

    /// Choose the output layout from a sample of the input variant columns.
    pub(super) fn sample_and_plan(
        &self,
        dispatcher: &DataFlowDispatcher,
        table: &ParquetTable,
    ) -> Result<(), SortKeyOrderError> {
        if self.variant_columns.is_empty() {
            return Ok(());
        }
        let sample = sample_variants(dispatcher, table, &self.variant_columns)?;
        self.plan_from_sample(&sample)
    }

    fn plan_from_sample(
        &self,
        sample: &[arrow_array::RecordBatch],
    ) -> Result<(), SortKeyOrderError> {
        let shredding = shredding::plan_shredding_from_sample(
            &self.declared_schema,
            self.variant_columns.iter().copied(),
            sample,
        )
        .map_err(|error| SortKeyOrderError::PlanShredding(error.into()))?;
        self.planned
            .set(Arc::new(shredding))
            .map_err(|_| "planned twice")
            .unwrap();
        Ok(())
    }

    /// The planned layout, if the sample for it has been read.
    pub(super) fn find_planned(&self) -> Option<&Arc<FileShredding>> {
        self.planned.get()
    }

    /// Physical schema used to write the footer after encoding begins.
    pub(super) fn planned_schema(&self) -> &SchemaRef {
        &self
            .planned
            .get()
            .expect("encoding requires a planned layout")
            .schema
    }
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
    let (requests, source) = request_channel(dispatcher, count);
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
                super::scan::input_projection(table, index, &projection)
                    .map_err(SortKeyOrderError::IncompatibleSchemas)?,
            ))
            .map_err(dispatch::UnaryError::from)?;
    }
    requests.close();
    let scan = compaction_scan(dispatcher, table, source, None);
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
