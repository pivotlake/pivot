//! The shell and PostgreSQL text columns share one unambiguous list
//! rendering. JSON arrays preserve ragged nesting, null elements and quoted
//! strings. A null list remains a SQL NULL in either wire format.

use arrow::json::writer::{Encoder, EncoderFactory, EncoderOptions, NullableEncoder, make_encoder};
use arrow_array::builder::StringViewBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{ArrowError, DataType, FieldRef, Schema};
use std::borrow::Cow;
use std::io::Write;
use std::sync::Arc;

/// Arrow's default JSON writer turns non-finite floats into nulls. Keep
/// those values distinguishable from null elements on the text boundary.
#[derive(Debug)]
struct ListEncoders;

impl EncoderFactory for ListEncoders {
    fn make_default_encoder<'a>(
        &self,
        _: &'a FieldRef,
        array: &'a dyn Array,
        _: &'a EncoderOptions,
    ) -> Result<Option<NullableEncoder<'a>>, ArrowError> {
        let encoder: Box<dyn Encoder + 'a> = match array.data_type() {
            DataType::Float32 => {
                Box::new(Floats::<f32>(array.as_primitive::<Float32Type>().values()))
            }
            DataType::Float64 => {
                Box::new(Floats::<f64>(array.as_primitive::<Float64Type>().values()))
            }
            _ => return Ok(None),
        };
        Ok(Some(NullableEncoder::new(encoder, array.nulls().cloned())))
    }
}

struct Floats<'a, T>(&'a [T]);

impl<T: Copy + Into<f64> + std::fmt::Debug> Encoder for Floats<'_, T> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        let value = self.0[idx];
        match value.into() {
            f64::INFINITY => out.extend_from_slice(br#""Infinity""#),
            f64::NEG_INFINITY => out.extend_from_slice(br#""-Infinity""#),
            v if v.is_nan() => out.extend_from_slice(br#""NaN""#),
            _ => write!(out, "{value:?}").expect("writing to memory cannot fail"),
        }
    }
}

pub(crate) fn lists_as_text(batch: &RecordBatch) -> Result<Cow<'_, RecordBatch>, ArrowError> {
    if !batch
        .columns()
        .iter()
        .any(|col| matches!(col.data_type(), DataType::List(_)))
    {
        return Ok(Cow::Borrowed(batch));
    }
    let schema = batch.schema();
    let mut fields = schema.fields().to_vec();
    let mut columns = batch.columns().to_vec();
    let options = EncoderOptions::default().with_encoder_factory(Arc::new(ListEncoders));
    let mut buffer = Vec::new();
    for (index, field) in schema.fields().iter().enumerate() {
        if !matches!(field.data_type(), DataType::List(_)) {
            continue;
        }
        let mut encoder = make_encoder(field, batch.column(index).as_ref(), &options)?;
        let mut text = StringViewBuilder::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            if encoder.is_null(row) {
                text.append_null();
            } else {
                buffer.clear();
                encoder.encode(row, &mut buffer);
                text.append_value(std::str::from_utf8(&buffer).expect("Arrow JSON is UTF-8"));
            }
        }
        fields[index] = Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8View));
        columns[index] = Arc::new(text.finish());
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map(Cow::Owned)
}
