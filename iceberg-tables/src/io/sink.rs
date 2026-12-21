//! The dataflow that writes an INSERT's rows into a table's data files: the
//! Arrow schema the files are written under, the partition keys they are cut
//! by, and the engine's upload sink that lands them in the table's store.
//!
//! The sink knows nothing about what records the files afterwards: an
//! INSERT's transaction and a compaction both drain what it uploaded and
//! commit it through their own table format.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, UInt32Array};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{ArrowError, DataType, Field, Schema};
use dispatch::{RecordBatchOperatorSpec, UnaryError};
use iceberg::spec::{NestedField, Schema as IcebergSchema, Type as IcebergType};
use object_storage::{ObjectPath, ObjectStore};
use parquet_engine::writing::upload::{UploadedFiles, upload_files_spec};
use parquet_engine::writing::{encode_record_batches_spec, unshred_batches_spec};
use planner::catalog::Column;

use crate::Result;
use crate::types::partitioning::PartitionKeys;

/// The file schema. A managed table without Iceberg metadata has optional
/// fields. For Iceberg, follow the table's actual ids and required flags all
/// the way down to the innermost element.
pub fn write_schema(columns: &[Column], iceberg: Option<&IcebergSchema>) -> Arc<Schema> {
    fn field(name: &str, data_type: DataType, source: Option<&NestedField>) -> Field {
        let mut metadata = HashMap::new();
        let mut nullable = true;
        let mut data_type = data_type;
        if let Some(source) = source {
            nullable = !source.required;
            metadata.insert(
                parquet_engine::PARQUET_FIELD_ID_METADATA_KEY.to_string(),
                source.id.to_string(),
            );
            if let (DataType::List(element), IcebergType::List(list)) =
                (&data_type, source.field_type.as_ref())
            {
                data_type = DataType::List(Arc::new(field(
                    "element",
                    element.data_type().clone(),
                    Some(&list.element_field),
                )));
            }
        }
        Field::new(name, data_type, nullable).with_metadata(metadata)
    }

    let fields = columns
        .iter()
        .map(|column| {
            let source = iceberg.map(|schema| {
                schema
                    .as_struct()
                    .field_by_name(&column.name)
                    .expect("declared column belongs to the Iceberg schema")
                    .as_ref()
            });
            let mut field = field(
                &column.name,
                planner::types::physical_arrow_type(&column.col_type),
                source,
            );
            // The variant extension tag lives on the field. The shredder needs
            // it to recognize a variant among other Arrow structs.
            if column.col_type == planner::types::Type::Variant {
                field
                    .metadata_mut()
                    .extend(parquet_engine::variant_extension_metadata());
            }
            field
        })
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

/// Apply the target schema by position, also stamping the element fields
/// stored *inside* Arrow list arrays. The checked constructors enforce the
/// required fields of the target, including its required list elements.
pub fn write_batch(
    schema: Arc<Schema>,
    mut columns: Vec<ArrayRef>,
) -> Result<RecordBatch, ArrowError> {
    fn stamp(array: &ArrayRef, data_type: &DataType) -> Result<ArrayRef, ArrowError> {
        let (Some(list), DataType::List(element)) =
            (array.as_any().downcast_ref::<ListArray>(), data_type)
        else {
            return Ok(array.clone());
        };
        let (offsets, values) = visible_children(list)?;
        let values = stamp(&values, element.data_type())?;
        Ok(Arc::new(ListArray::try_new(
            element.clone(),
            offsets,
            values,
            list.nulls().cloned(),
        )?))
    }

    for (column, field) in columns.iter_mut().zip(schema.fields()) {
        if matches!(field.data_type(), DataType::List(_)) {
            *column = stamp(column, field.data_type())?;
        }
    }
    RecordBatch::try_new(schema, columns)
}

/// Child values outside a slice or under null lists are not part of the
/// insert. In particular, a null there cannot violate a required element.
fn visible_children(list: &ListArray) -> Result<(OffsetBuffer<i32>, ArrayRef), ArrowError> {
    let offsets = list.offsets();
    if list.null_count() > 0
        && (0..list.len()).any(|i| list.is_null(i) && list.value_length(i) != 0)
    {
        let lengths = (0..list.len()).map(|i| {
            if list.is_valid(i) {
                list.value_length(i) as usize
            } else {
                0
            }
        });
        let indices = UInt32Array::from_iter_values(
            (0..list.len())
                .filter(|&i| list.is_valid(i))
                .flat_map(|i| offsets[i] as u32..offsets[i + 1] as u32),
        );
        let values = arrow_select::take::take(list.values(), &indices, None)?;
        return Ok((OffsetBuffer::from_lengths(lengths), values));
    }
    let start = offsets[0];
    let end = offsets[list.len()];
    let values = list.values().slice(start as usize, (end - start) as usize);
    let offsets = if start == 0 {
        offsets.clone()
    } else {
        OffsetBuffer::new(
            offsets
                .iter()
                .map(|offset| offset - start)
                .collect::<Vec<_>>()
                .into(),
        )
    };
    Ok((offsets, values))
}

/// Where an INSERT's files go and what shape they take: everything the sink
/// needs to know about the table it writes into.
pub struct InsertTarget {
    /// The queue each file is reported on. The statement's transaction
    /// holds the same value, and takes from it what it commits or discards.
    pub uploaded_files: UploadedFiles,
    /// The store the files are written to, with the credentials its writes
    /// need.
    pub store: Arc<dyn ObjectStore>,
    /// The directory of the store the files are written into.
    pub directory: ObjectPath,
    pub columns: Vec<Column>,
    /// Arrow fields including ids and nullability at every depth.
    pub schema: Arc<Schema>,
    /// How the files are cut by the table's partition spec, and what each
    /// file's partition values are.
    pub partition_keys: PartitionKeys,
    pub sort_by: Vec<String>,
}

impl InsertTarget {
    /// Build the dataflow that writes `input`'s rows into this target as
    /// Parquet and emits the inserted-row count. Each finished file is pushed
    /// onto the target's `uploaded_files` for the statement's transaction to
    /// commit; `on_start` runs once as the dataflow is built, before any file
    /// can land, which is where the caller stages what commits or discards
    /// them. This is the write mirror of the scan's
    /// [`table_input_with_filter_and_eq_predicates`](parquet_engine::table_input_with_filter_and_eq_predicates):
    /// it wires the encode pipeline into the engine's upload sink. Called on
    /// the coordinating thread, where the store's write credentials are primed
    /// for the workers.
    pub fn build_insert_spec(
        &self,
        on_start: Box<dyn FnOnce() + Send>,
        input: RecordBatchOperatorSpec,
    ) -> Result<RecordBatchOperatorSpec> {
        self.store.prepare_write()?;
        // In `INSERT INTO x VALUES (...)`, VALUES emits batches with unnamed columns
        // because only INSERT knows which table columns receive the rows. The
        // planner has already bound and cast each expression to its target column
        // by position, so stamp the table's declared schema onto the batches, and
        // append the derived partition keys after it.
        let batch_schema = Arc::new(Schema::new(
            self.schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .chain(self.partition_keys.derived_fields())
                .collect::<Vec<_>>(),
        ));
        // Selecting a variant column out of a table hands over the physical shape
        // that table shredded it into, while the column declared here is the
        // plain pair. Reassemble the documents, so the rows are shredded for the
        // file they land in rather than carrying the source table's layout across.
        let partition_keys = Arc::new(self.partition_keys.clone());
        let input = unshred_batches_spec(input).project({
            let batch_schema = batch_schema.clone();
            move || {
                let partition_keys = Arc::clone(&partition_keys);
                let batch_schema = batch_schema.clone();
                move |batch| {
                    let mut columns = batch.columns().to_vec();
                    columns.extend(
                        partition_keys
                            .derive(batch.columns())
                            .map_err(|error| UnaryError::Operator(Box::new(error)))?,
                    );
                    // The checked constructor refuses a NULL under a REQUIRED
                    // column, which fails the INSERT rather than storing it.
                    Ok(write_batch(batch_schema.clone(), columns)?)
                }
            }
        });

        const TARGET_ROWS_PER_GROUP: usize = 128 * 1024;
        // This target measures retained Arrow data, not encoded Parquet bytes. The
        // collector applies it to each pending partition file and cuts only after
        // adding a complete batch. Compression and encoding normally make the
        // resulting files substantially smaller on disk.
        const TARGET_IN_MEMORY_BYTES_PER_FILE: usize = 900 * 1024 * 1024;
        let encoded = encode_record_batches_spec(
            input,
            batch_schema,
            self.partition_keys.partitioning(),
            self.sort_by.clone().into(),
            TARGET_ROWS_PER_GROUP,
            TARGET_IN_MEMORY_BYTES_PER_FILE,
        );
        Ok(upload_files_spec(
            self.uploaded_files.clone(),
            Arc::clone(&self.store),
            self.directory.clone(),
            self.columns.clone().into(),
            Some(on_start),
            encoded,
        ))
    }
}
