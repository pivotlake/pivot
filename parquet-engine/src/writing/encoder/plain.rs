//! The PLAIN encode path: cut a leaf into pages and PLAIN-encode each.
//!
//! A page's body is its definition levels (for a leaf that has any) followed by
//! the stored values back to back — fixed-width values little-endian, booleans
//! one bit each, BYTE_ARRAY values a 4-byte LE length prefix then the bytes.
//! [`encode_into`] is also reused by [`dictionary`](super::dictionary) to encode
//! a dictionary page's distinct values.

use crate::thrift::general::{CompressionCodec, Encoding};
use arrow_array::{Array, BooleanArray};
use arrow_schema::DataType;

use super::super::error::{WriteError, WriteResult};
use super::super::leaves::Leaf;
use super::super::types::EncodedPage;
use super::pages::{self, PageAssembler, PageKind, PageRange};

/// Encode one PLAIN data page: the page's rows' definition levels, then its
/// stored values. A page counts its rows, not its values — the absent rows have
/// a level but nothing in the value stream.
pub(super) fn encode_data_page(
    leaf: &Leaf<impl super::ColumnValues>,
    range: PageRange,
    codec: CompressionCodec,
    page_assembler: &mut PageAssembler,
) -> WriteResult<EncodedPage> {
    let num_rows = range.rows.len();
    let levels = leaf.def_levels.as_ref().map(|levels| &levels[range.rows]);
    let mut body = pages::start_data_page_body(levels, leaf.max_def_level);
    macro_rules! encode {
        ($array:ty, $write:expr) => {{
            let values = leaf.values.typed::<$array>(range.values)?;
            for (position, value) in values.enumerate() {
                ($write)(value, &mut body, position);
            }
        }};
    }
    with_plain_type!(leaf.values.value_type(), encode);

    page_assembler.assemble_page(
        num_rows as i64,
        body,
        PageKind::Data {
            num_values: num_rows,
            encoding: Encoding::PLAIN,
        },
        codec,
    )
}

/// Choose the Arrow type and the PLAIN byte representation once per leaf.
/// Both the contiguous writer and the compaction writer use the same rules.
macro_rules! with_plain_type {
    ($data_type:expr, $encode:ident) => {{
        use crate::DecimalWriteStorage;
        use arrow_array::*;
        use arrow_schema::{DataType, TimeUnit};
        macro_rules! fixed {
            ($array:ty, $physical:ty) => {
                $encode!($array, |value, bytes: &mut Vec<u8>, _| {
                    bytes.extend_from_slice(&(value as $physical).to_le_bytes())
                })
            };
        }
        macro_rules! decimal {
            ($array:ty, $precision:expr) => {
                match crate::decimal_write_storage(*$precision) {
                    DecimalWriteStorage::Int32 => fixed!($array, i32),
                    DecimalWriteStorage::Int64 => fixed!($array, i64),
                    DecimalWriteStorage::FixedLen => {
                        $encode!($array, |value, bytes: &mut Vec<u8>, _| {
                            bytes.extend_from_slice(&(value as i128).to_be_bytes())
                        })
                    }
                }
            };
        }
        match $data_type {
            DataType::Boolean => $encode!(
                BooleanArray,
                |value: bool, bytes: &mut Vec<u8>, index: usize| {
                    if index.is_multiple_of(8) {
                        bytes.push(0);
                    }
                    // The values may follow other bytes, so the byte that
                    // takes this bit is the last one and not `index / 8`.
                    *bytes.last_mut().expect("a byte was pushed for this bit") |=
                        (value as u8) << (index % 8);
                }
            ),
            DataType::Int8 => fixed!(Int8Array, i32),
            DataType::Int16 => fixed!(Int16Array, i32),
            DataType::Int32 => fixed!(Int32Array, i32),
            DataType::Int64 => fixed!(Int64Array, i64),
            DataType::UInt8 => fixed!(UInt8Array, u32),
            DataType::UInt16 => fixed!(UInt16Array, u32),
            DataType::UInt32 => fixed!(UInt32Array, u32),
            DataType::UInt64 => fixed!(UInt64Array, u64),
            DataType::Date32 => fixed!(Date32Array, i32),
            DataType::Timestamp(TimeUnit::Microsecond, _) => fixed!(TimestampMicrosecondArray, i64),
            DataType::Float32 => fixed!(Float32Array, f32),
            DataType::Float64 => fixed!(Float64Array, f64),
            DataType::Decimal64(precision, _) => decimal!(Decimal64Array, precision),
            DataType::Decimal128(precision, _) => decimal!(Decimal128Array, precision),
            DataType::Utf8 => $encode!(StringArray, |value: &str, bytes, _| {
                super::plain::write_bytes(value.as_bytes(), bytes)
            }),
            DataType::Utf8View => $encode!(StringViewArray, |value: &str, bytes, _| {
                super::plain::write_bytes(value.as_bytes(), bytes)
            }),
            DataType::BinaryView => $encode!(BinaryViewArray, |value: &[u8], bytes, _| {
                super::plain::write_bytes(value, bytes)
            }),
            other => return Err(WriteError::UnsupportedType(other.clone())),
        }
    }};
}
pub(super) use with_plain_type;

pub(super) fn write_bytes(value: &[u8], bytes: &mut Vec<u8>) {
    bytes.extend_from_slice(&(value.len() as u32).to_le_bytes());
    bytes.extend_from_slice(value);
}

/// Append `array`'s PLAIN-encoded values to `out`: fixed-width values
/// little-endian (except wide decimals, whose fixed-length bytes are
/// big-endian), booleans one bit each, BYTE_ARRAY values a length-prefixed
/// copy.
///
/// Parquet stores only the values that are present, so a leaf's absent rows are
/// already dropped by the time they reach here (see
/// [`leaves`](super::super::leaves)) — a null left in the array would mean a field
/// nullable in the data but required in the schema, which would silently write
/// the wrong values, so it errors instead.
pub(super) fn encode_into(array: &dyn Array, out: &mut Vec<u8>) -> WriteResult<()> {
    if array.null_count() > 0 {
        return Err(WriteError::NullsInRequiredColumn {
            nulls: array.null_count(),
        });
    }
    if array.data_type() == &DataType::Boolean {
        let values = downcast::<BooleanArray>(array)?;
        out.extend_from_slice(&values.values().sliced()[..array.len().div_ceil(8)]);
        return Ok(());
    }
    macro_rules! encode {
        ($array:ty, $write:expr) => {{
            let values = downcast::<$array>(array)?;
            for row in 0..array.len() {
                ($write)(values.value(row), &mut *out, row);
            }
        }};
    }
    with_plain_type!(array.data_type(), encode);
    Ok(())
}

fn downcast<A: 'static>(array: &dyn Array) -> WriteResult<&A> {
    array
        .as_any()
        .downcast_ref::<A>()
        .ok_or(WriteError::Downcast {
            expected: std::any::type_name::<A>(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::*;

    /// A string-view value longer than 12 bytes lives in an external buffer, not
    /// inline in the view; the encoder must follow the view to it and write the
    /// full bytes (length prefix + data), not the inline prefix.
    #[test]
    fn encodes_long_string_view_from_its_buffer() {
        let short = "ab";
        let long = "this string is well past twelve bytes";
        let array = StringViewArray::from(vec![short, long]);

        let mut out = Vec::new();
        encode_into(&array, &mut out).unwrap();

        let mut expected = Vec::new();
        for s in [short, long] {
            expected.extend_from_slice(&(s.len() as u32).to_le_bytes());
            expected.extend_from_slice(s.as_bytes());
        }
        assert_eq!(out, expected);
    }

    /// A wide decimal value encodes as its unscaled integer's 16 big-endian
    /// two's-complement bytes, with no length prefix; a negative value is
    /// sign-filled from the left.
    #[test]
    fn encodes_wide_decimals_as_16_big_endian_bytes() {
        let array = Decimal128Array::from(vec![12345_i128, -2_i128])
            .with_precision_and_scale(20, 2)
            .unwrap();

        let mut out = Vec::new();
        encode_into(&array, &mut out).unwrap();

        // 12345 = 0x3039 right-aligned in 16 bytes; -2 = 0xff..fe.
        let mut expected = vec![0u8; 14];
        expected.extend_from_slice(&[0x30, 0x39]);
        expected.extend_from_slice(&[0xff; 15]);
        expected.push(0xfe);
        assert_eq!(out, expected);
    }

    /// A narrow decimal value encodes little-endian in the integer width its
    /// precision selects: 8 bytes up to 18 digits, 4 bytes up to 9.
    #[test]
    fn encodes_narrow_decimals_as_little_endian_ints() {
        let int64_form = Decimal64Array::from(vec![12345_i64, -2_i64])
            .with_precision_and_scale(10, 2)
            .unwrap();
        let int32_form = Decimal64Array::from(vec![12345_i64, -2_i64])
            .with_precision_and_scale(5, 2)
            .unwrap();

        let mut int64_out = Vec::new();
        encode_into(&int64_form, &mut int64_out).unwrap();
        let mut int32_out = Vec::new();
        encode_into(&int32_form, &mut int32_out).unwrap();

        let mut expected64 = 12345_i64.to_le_bytes().to_vec();
        expected64.extend_from_slice(&(-2_i64).to_le_bytes());
        assert_eq!(int64_out, expected64);
        let mut expected32 = 12345_i32.to_le_bytes().to_vec();
        expected32.extend_from_slice(&(-2_i32).to_le_bytes());
        assert_eq!(int32_out, expected32);
    }

    /// The precision picks the storage, not the carrier: a `Decimal128` array
    /// at a narrow precision writes the same bytes as the `Decimal64` form.
    #[test]
    fn precision_decides_the_decimal_storage_regardless_of_carrier() {
        let narrow = Decimal64Array::from(vec![12345_i64, -2_i64])
            .with_precision_and_scale(10, 2)
            .unwrap();
        let wide = Decimal128Array::from(vec![12345_i128, -2_i128])
            .with_precision_and_scale(10, 2)
            .unwrap();

        let mut narrow_out = Vec::new();
        encode_into(&narrow, &mut narrow_out).unwrap();
        let mut wide_out = Vec::new();
        encode_into(&wide, &mut wide_out).unwrap();

        assert_eq!(narrow_out, wide_out);
    }

    /// A variant's `metadata`/`value` leaves are binary, and encode as
    /// length-prefixed bytes just like strings do.
    #[test]
    fn encodes_binary_view_values() {
        let array = BinaryViewArray::from(vec![b"\x01\x02".as_slice(), b"\xff".as_slice()]);

        let mut out = Vec::new();
        encode_into(&array, &mut out).unwrap();

        assert_eq!(out, vec![2, 0, 0, 0, 1, 2, 1, 0, 0, 0, 255]);
    }
}
