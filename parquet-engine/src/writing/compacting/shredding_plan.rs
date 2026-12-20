//! Choose one output layout before any output group is encoded.

use super::{SortKeyOrderError, request_channel};
use crate::op_err;
use crate::reading::compaction_scan;
use crate::types::table::unshredded_variant_fields;
use crate::writing::shredding::{self, FileShredding};
use crate::{ParquetTable, QueryRowGroupMetadata, RowSelection};
use arrow_schema::{DataType, Schema, SchemaRef};
use dispatch::{DataFlowDispatcher, Projection, UnaryResult};
use std::sync::{Arc, OnceLock};

const SHREDDING_SAMPLE_ROW_GROUPS: usize = 8;

/// The layout of a compaction's output. Planning it reads a sample of the
/// variant columns, and nothing but the encoding of a column waits for that:
/// the sort keys are read and merged meanwhile, and whoever encodes finds the
/// layout here once it is planned.
pub(super) struct OutputLayout {
    /// The output's columns, each variant column still as it is declared.
    pub(super) declared_schema: SchemaRef,
    /// Top-level column indices to read from the input for layout planning.
    variant_columns: Vec<usize>,
    /// The planned layout, or why the sample for it could not be read.
    planned: OnceLock<Result<Arc<FileShredding>, String>>,
}

impl OutputLayout {
    /// The layout of what `table`'s rows compact into, planned already when
    /// it takes no sample.
    pub(super) fn start(table: &ParquetTable) -> Result<Arc<Self>, SortKeyOrderError> {
        let declared_schema = output_schema(table)?;
        let variant_columns: Vec<_> = declared_schema
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(index, field)| crate::is_variant_field(field).then_some(index))
            .collect();
        let layout = Self {
            declared_schema,
            variant_columns,
            planned: OnceLock::new(),
        };
        if layout.variant_columns.is_empty() || table.total_rows() == 0 {
            layout.plan_from_sample(&[])?;
        }
        Ok(Arc::new(layout))
    }

    /// Whether the layout still waits for [`Self::sample_and_plan`].
    pub(super) fn is_unplanned(&self) -> bool {
        self.planned.get().is_none()
    }

    /// Read the sample of `table`'s variant columns and plan the layout from
    /// it. The workers are woken, since one may hold columns back for it.
    pub(super) fn sample_and_plan(
        &self,
        dispatcher: &DataFlowDispatcher,
        table: &ParquetTable,
    ) -> Result<(), SortKeyOrderError> {
        // The caller cannot join the sampling thread until the coordinator
        // finishes. Publish a failure even if sampling unwinds, or both wait
        // for each other indefinitely.
        let planned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let sample = sample_variants(dispatcher, table, &self.variant_columns)?;
            self.plan_from_sample(&sample)
        }))
        .unwrap_or_else(|panic| {
            let _ = self.planned.set(Err("variant sampling panicked".into()));
            dispatcher.waker_set().notify_all();
            std::panic::resume_unwind(panic)
        });
        if let Err(error) = &planned {
            // Whoever waits for the layout fails with this in place of waiting on.
            let _ = self.planned.set(Err(error.to_string()));
        }
        dispatcher.waker_set().notify_all();
        planned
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
            .set(Ok(Arc::new(shredding)))
            .map_err(|_| "planned twice")
            .unwrap();
        Ok(())
    }

    /// The planned layout, if the sample for it has been read.
    pub(super) fn find_planned(&self) -> UnaryResult<Option<&Arc<FileShredding>>> {
        match self.planned.get() {
            None => Ok(None),
            Some(Ok(shredding)) => Ok(Some(shredding)),
            Some(Err(reason)) => Err(op_err(std::io::Error::other(format!(
                "the output layout could not be planned: {reason}"
            )))),
        }
    }

    /// The schema the output files are written with. Only for a caller that
    /// holds encoded columns, which are encoded with the planned layout.
    pub(super) fn planned_schema(&self) -> &SchemaRef {
        match self.planned.get() {
            Some(Ok(shredding)) => &shredding.schema,
            _ => panic!("columns are encoded only once the output layout is planned"),
        }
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
                super::input_projection(table, index, &projection)
                    .map_err(SortKeyOrderError::IncompatibleSchemas)?,
            ))
            .map_err(dispatch::UnaryError::from)?;
    }
    requests.close();
    let scan = compaction_scan(dispatcher, table, source, false, false);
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
