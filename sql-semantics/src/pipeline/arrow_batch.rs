//! The code behind the functions on batches that Arrow has only in parts.
//!
//! Verus does not read this file. It has to do what `batch` says.

use crate::pipeline::column_value::{Days, Microseconds, Nanoseconds, TimeOfDay};
use crate::pipeline::new_column::MAX_NEW_ROWS;
use crate::pipeline::operator::create_error;
use crate::pipeline::ring_memory::SlabAllocator;
use crate::sql::function::FunctionEvaluator;
use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal64Type, Decimal128Type};
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, StructArray, make_array};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use dispatch::arrays::take;
use dispatch::arrays::variant::unify_variant_layouts;
use dispatch::{UnaryError, VariantExtract};
use parquet_variant::VariantPathElement;
use parquet_variant_compute::{VariantArray, cast_to_variant};
use planner::expression::extract_variant_path;
use planner::types::{Type, physical_arrow_type};
use std::slice;
use std::sync::Arc;

pub(crate) fn cast_column(
    batch: &RecordBatch,
    column: usize,
    column_type: &Type,
) -> Result<RecordBatch, UnaryError> {
    let data_type = physical_arrow_type(column_type);
    let mut columns = batch.columns().to_vec();
    columns[column] = convert_to_type(&columns[column], &data_type)
        .map_err(|error| UnaryError::Operator(error.into()))?;
    create_with_type(batch, columns, column, data_type)
}

/// The batch with new `columns`, of which `column` has a new type.
fn create_with_type(
    batch: &RecordBatch,
    columns: Vec<ArrayRef>,
    column: usize,
    data_type: DataType,
) -> Result<RecordBatch, UnaryError> {
    let schema = batch.schema();
    let fields = schema.fields().iter().enumerate().map(|(i, field)| {
        if i == column {
            Arc::new(field.as_ref().clone().with_data_type(data_type.clone()))
        } else {
            field.clone()
        }
    });
    let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
    RecordBatch::try_new(schema, columns).map_err(|error| UnaryError::Operator(error.into()))
}

pub(crate) fn reinterpret_column(
    batch: &RecordBatch,
    column: usize,
    column_type: &Type,
) -> Result<RecordBatch, UnaryError> {
    let data_type = physical_arrow_type(column_type);
    let mut columns = batch.columns().to_vec();
    columns[column] = reinterpret_as_type(&columns[column], &data_type)
        .map_err(|error| UnaryError::Operator(error.into()))?;
    create_with_type(batch, columns, column, data_type)
}

/// The integers that Arrow holds for `column`, as values of a `data_type`.
pub(crate) fn reinterpret_as_type(
    column: &ArrayRef,
    data_type: &DataType,
) -> Result<ArrayRef, ArrowError> {
    if column.data_type() == data_type {
        return Ok(column.clone());
    }
    // Arrow holds a boolean as a bit, so these need a new column.
    if *column.data_type() == DataType::Boolean || *data_type == DataType::Boolean {
        return convert_to_type(column, data_type);
    }
    let data = column.to_data().into_builder().data_type(data_type.clone());
    let column = make_array(data.build()?);
    match data_type {
        DataType::Decimal64(precision, _) => column
            .as_primitive::<Decimal64Type>()
            .validate_decimal_precision(*precision)?,
        DataType::Decimal128(precision, _) => column
            .as_primitive::<Decimal128Type>()
            .validate_decimal_precision(*precision)?,
        _ => {}
    }
    Ok(column)
}

pub(crate) fn select_rows(
    batch: &RecordBatch,
    allocator: &mut SlabAllocator,
    positions: &[u32],
) -> Result<RecordBatch, UnaryError> {
    if positions.len() > MAX_NEW_ROWS {
        return Err(create_error(
            "more rows are selected than a new batch can have",
        ));
    }
    let columns = batch.columns().iter();
    let columns = columns
        .map(|column| take(allocator, column, positions))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| UnaryError::Operator(error.into()))?;
    // A batch without columns still has rows.
    let options = RecordBatchOptions::new().with_row_count(Some(positions.len()));
    RecordBatch::try_new_with_options(batch.schema(), columns, &options)
        .map_err(|error| UnaryError::Operator(error.into()))
}

pub(crate) fn join_columns(batch: &RecordBatch, other: &RecordBatch) -> RecordBatch {
    let (left, right) = (batch.schema(), other.schema());
    let fields: Vec<_> = left
        .fields()
        .iter()
        .chain(right.fields())
        .cloned()
        .collect();
    let columns = [batch.columns(), other.columns()].concat();
    // A batch without columns still has rows.
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
        .expect("both batches have as many rows")
}

pub(crate) fn call_function(
    batch: &RecordBatch,
    evaluator: &mut FunctionEvaluator,
) -> Result<ArrayRef, UnaryError> {
    let results = (evaluator.evaluate)(batch);
    Ok(results.into_array(batch.num_rows()))
}

pub(crate) fn read_extract(
    batch: &RecordBatch,
    column: usize,
    extract: &VariantExtract,
) -> Result<ArrayRef, UnaryError> {
    let path = extract.path.iter();
    let path = path.map(|field| VariantPathElement::field(field.as_str()));
    extract_variant_path(
        batch.column(column),
        path.collect(),
        extract.as_type.as_ref(),
    )
    .map_err(|error| UnaryError::Operator(error.into()))
}

/// What the two parts of variants are, which are NULL where one of the parts is.
pub(crate) fn create_variants(metadata: ArrayRef, values: ArrayRef) -> ArrayRef {
    let nulls = NullBuffer::union(metadata.nulls(), values.nulls());
    create_variant_array(vec![metadata, values], nulls)
}

pub(crate) fn create_typed_variants(
    metadata: ArrayRef,
    values: Option<ArrayRef>,
    typed_values: ArrayRef,
) -> Result<ArrayRef, UnaryError> {
    // The structs of such a column would not be values, but some of the fields of objects.
    if typed_values.data_type().is_nested() {
        return Err(create_error("a variant cannot have a value of this type"));
    }
    let row_count = metadata.len();
    let has_value = |column: &ArrayRef| match column.nulls() {
        Some(nulls) => nulls.inner().clone(),
        None => BooleanBuffer::new_set(row_count),
    };
    let mut is_there = has_value(&typed_values);
    if let Some(values) = &values {
        let has_other = has_value(values);
        if (&is_there & &has_other).count_set_bits() > 0 {
            return Err(create_error("a variant has two values"));
        }
        is_there = &is_there | &has_other;
    }
    let nulls = NullBuffer::union(metadata.nulls(), Some(&NullBuffer::new(is_there)));

    let columns = [
        ("metadata", Some(metadata), false),
        ("value", values, true),
        ("typed_value", Some(typed_values), true),
    ];
    let columns = columns.into_iter();
    let (fields, columns): (Vec<_>, Vec<_>) = columns
        .filter_map(|(name, column, can_be_null)| {
            let column = column?;
            let field = Field::new(name, column.data_type().clone(), can_be_null);
            Some((field, column))
        })
        .unzip();
    StructArray::try_new(fields.into(), columns, nulls)
        .and_then(|variants| VariantArray::try_new(&variants))
        .map(|variants| Arc::new(variants.into_inner()) as ArrayRef)
        .map_err(|error| UnaryError::Operator(error.into()))
}

pub(crate) fn convert_to_variants(values: &ArrayRef) -> Result<ArrayRef, UnaryError> {
    let variants = cast_to_variant(values).map_err(|error| UnaryError::Operator(error.into()))?;
    let (_, parts, nulls) = variants.into_inner().into_parts();
    Ok(create_variant_array(parts, nulls))
}

/// `parts` are the metadata and the values. The fields are those of any other column of variants.
fn create_variant_array(parts: Vec<ArrayRef>, nulls: Option<NullBuffer>) -> ArrayRef {
    let DataType::Struct(fields) = physical_arrow_type(&Type::Variant) else {
        unreachable!("pivot holds a variant as a struct")
    };
    Arc::new(StructArray::new(fields, parts, nulls))
}

pub(crate) fn create(columns: Vec<ArrayRef>) -> RecordBatch {
    let columns = columns
        .into_iter()
        .enumerate()
        .map(|(i, column)| (i.to_string(), column, true));
    RecordBatch::try_from_iter_with_nullable(columns).expect("the columns have as many values")
}

pub(crate) fn create_with_last_schema(
    columns: Vec<ArrayRef>,
    last_schema: &mut Option<SchemaRef>,
) -> RecordBatch {
    let data_types = || columns.iter().map(|column| column.data_type());
    if let Some(schema) = last_schema
        && data_types().eq(schema.fields().iter().map(|field| field.data_type()))
    {
        return RecordBatch::try_new(schema.clone(), columns)
            .expect("the columns have as many values");
    }
    let batch = create(columns);
    *last_schema = Some(batch.schema());
    batch
}

pub(crate) fn concat(batches: Vec<RecordBatch>) -> RecordBatch {
    // Batches can hold a variant in different ways.
    let batches = unify_variant_layouts(batches).expect("each variant can be read");
    concat_batches(&batches[0].schema(), &batches).expect("the batches have the same columns")
}

/// The same values, held as a `data_type`. Fails if that does not have one of them.
pub(crate) fn convert_to_type(
    column: &ArrayRef,
    data_type: &DataType,
) -> Result<ArrayRef, ArrowError> {
    match (column.data_type(), data_type) {
        (own_type, data_type) if own_type == data_type => return Ok(column.clone()),
        // More digits only change the type.
        (DataType::Decimal64(digits, own_scale), DataType::Decimal64(most_digits, scale))
            if own_scale == scale && digits <= most_digits =>
        {
            let decimals = column.as_primitive::<Decimal64Type>().clone();
            return Ok(Arc::new(
                decimals.with_precision_and_scale(*most_digits, *scale)?,
            ));
        }
        (DataType::Decimal128(digits, own_scale), DataType::Decimal128(most_digits, scale))
            if own_scale == scale && digits <= most_digits =>
        {
            let decimals = column.as_primitive::<Decimal128Type>().clone();
            return Ok(Arc::new(
                decimals.with_precision_and_scale(*most_digits, *scale)?,
            ));
        }
        _ => {}
    }
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    cast_with_options(column, data_type, &options)
}

/// `integers` as the type that says what they count.
pub(crate) fn wrap_integers<N, W: WrapsInteger<N>>(integers: &[N]) -> &[W] {
    // SAFETY: a `W` is an `N` and nothing else.
    unsafe { slice::from_raw_parts(integers.as_ptr().cast(), integers.len()) }
}

/// The bits from `start` on, which can begin inside a byte. There have to be eight.
#[inline(always)]
pub(crate) fn read_eight_bits(bytes: &[u8], start: usize) -> u8 {
    let shift = start % 8;
    let last = (start + 7) / 8;
    let two_bytes = [bytes[start / 8], bytes[last]];
    (u16::from_le_bytes(two_bytes) >> shift) as u8
}

/// The integers that `counts` are.
pub(crate) fn unwrap_integers<N, W: WrapsInteger<N>>(counts: &[W]) -> &[N] {
    // SAFETY: a `W` is an `N` and nothing else.
    unsafe { slice::from_raw_parts(counts.as_ptr().cast(), counts.len()) }
}

/// A type that only has a field of type `N`, and is marked as `repr(transparent)`.
///
/// # Safety
///
/// This has to be true.
pub(crate) unsafe trait WrapsInteger<N> {}

unsafe impl WrapsInteger<i64> for Microseconds {}
unsafe impl WrapsInteger<i64> for Nanoseconds {}
unsafe impl WrapsInteger<i64> for TimeOfDay {}
unsafe impl WrapsInteger<i32> for Days {}
