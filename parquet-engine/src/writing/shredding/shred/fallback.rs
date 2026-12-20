//! Move typed paths back into a binary variant object. Parquet orders the
//! directory by field name, but each offset is relative to the payload and
//! payloads can appear in any order. Keep the old payload as one byte range
//! and append only the values that came from typed columns.

use super::{ByteViewColumn, empty_fallback};
use crate::writing::error::{WriteError, WriteResult};
use arrow_array::types::{BinaryViewType, Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef, BinaryViewArray, StructArray, cast::AsArray};
use arrow_schema::{ArrowError, DataType};
use dispatch::memory::SlabAllocator;
use parquet_variant::VariantMetadata;
use std::sync::Arc;

// Parquet Variant binary encoding. The first two bits identify the basic
// type. The remaining bits describe the primitive, string length or object.
const TYPE_BITS: u8 = 2;
const OBJECT: u8 = 2;
const SHORT_STRING: u8 = 1;
const MAX_SHORT_STRING: usize = (u8::MAX >> TYPE_BITS) as usize;
const INT64: u8 = 6 << TYPE_BITS;
const DOUBLE: u8 = 7 << TYPE_BITS;
const STRING: u8 = 16 << TYPE_BITS;
const OFFSET_SHIFT: u8 = TYPE_BITS;
const ID_SHIFT: u8 = OFFSET_SHIFT + 2;
const LARGE_OBJECT: u8 = 1 << (ID_SHIFT + 2);
const TWO_BITS: u8 = 0b11;
const EMPTY_OBJECT: &[u8] = &[OBJECT, 0, 0];

fn invalid(message: &str) -> WriteError {
    ArrowError::InvalidArgumentError(message.into()).into()
}

/// Files from other writers can have additional typed leaf kinds, which
/// the general Arrow unshredder handles.
pub(in crate::writing::shredding) fn supports(object: &StructArray) -> bool {
    object.columns().iter().all(|column| {
        let Some(pair) = column.as_struct_opt() else {
            return false;
        };
        match pair.column_by_name("typed_value") {
            None => true,
            Some(typed) => match typed.data_type() {
                DataType::Int64 | DataType::Float64 | DataType::Utf8View => true,
                DataType::Struct(_) => supports(typed.as_struct()),
                _ => false,
            },
        }
    })
}

/// Removing an entire object must preserve {} even if it had no children
/// on a particular row. A partial fallback can instead be absent there.
pub(in crate::writing::shredding) fn plain_object(
    document: &StructArray,
    pair: &StructArray,
    object: &StructArray,
    allocator: &mut SlabAllocator,
) -> WriteResult<ArrayRef> {
    let fallback = pair
        .column_by_name("value")
        .cloned()
        .unwrap_or_else(|| empty_fallback(object.len(), allocator));
    write_objects(document, fallback, object, true, allocator)
}

pub(in crate::writing::shredding) fn merge(
    document: &StructArray,
    fallback: ArrayRef,
    removed: &StructArray,
    allocator: &mut SlabAllocator,
) -> WriteResult<ArrayRef> {
    write_objects(document, fallback, removed, false, allocator)
}

/// One field being moved. A value of the wrong type already has its binary
/// encoding in the field's own fallback. Both columns null means absent.
struct RemovedField<'a> {
    name: &'a str,
    fallback: Option<ArrayRef>,
    typed: Option<&'a ArrayRef>,
}

impl RemovedField<'_> {
    fn value(&self, row: usize) -> WriteResult<Option<Value<'_>>> {
        let binary = self.fallback.as_ref().filter(|array| array.is_valid(row));
        let Some(typed) = self.typed.filter(|array| array.is_valid(row)) else {
            return Ok(binary.map(|array| Value::Encoded(array.as_binary_view().value(row))));
        };
        if binary.is_some() {
            return Err(invalid("variant field has both a scalar and a fallback"));
        }
        Ok(Some(match typed.data_type() {
            DataType::Int64 => Value::Number(
                INT64,
                typed.as_primitive::<Int64Type>().value(row).to_le_bytes(),
            ),
            DataType::Float64 => Value::Number(
                DOUBLE,
                typed.as_primitive::<Float64Type>().value(row).to_le_bytes(),
            ),
            DataType::Utf8View => Value::Text(typed.as_string_view().value(row).as_bytes()),
            other => return Err(WriteError::UnsupportedType(other.clone())),
        }))
    }
}

fn write_objects(
    document: &StructArray,
    fallback: ArrayRef,
    removed: &StructArray,
    whole_object: bool,
    allocator: &mut SlabAllocator,
) -> WriteResult<ArrayRef> {
    let mut fields = Vec::with_capacity(removed.num_columns());
    for (field, column) in removed.fields().iter().zip(removed.columns()) {
        let pair = column.as_struct();
        let typed = pair.column_by_name("typed_value");
        let (fallback, typed) = if let Some(nested) = typed.and_then(|array| array.as_struct_opt())
        {
            (Some(plain_object(document, pair, nested, allocator)?), None)
        } else {
            (pair.column_by_name("value").cloned(), typed)
        };
        fields.push(RemovedField {
            name: field.name(),
            fallback,
            typed,
        });
    }
    fields.sort_unstable_by_key(|field| field.name);

    let metadata = document["metadata"].as_binary_view();
    let original = fallback.as_binary_view();
    let mut output = ByteViewColumn::<BinaryViewType>::with_capacity(allocator, removed.len());
    let mut additions = Vec::with_capacity(fields.len());
    let mut directory = Vec::new();
    let mut source_blocks = vec![None; original.data_buffers().len()];

    for row in 0..removed.len() {
        if document.is_null(row) {
            output.append_null();
            continue;
        }
        additions.clear();
        if removed.is_valid(row) {
            for field in &fields {
                if let Some(value) = field.value(row)? {
                    additions.push((field.name, value));
                }
            }
        }
        if additions.is_empty() {
            if original.is_valid(row) {
                output.reuse_view(original, row, &mut source_blocks);
            } else if whole_object && removed.is_valid(row) {
                output.append_value(EMPTY_OBJECT, allocator);
            } else {
                output.append_null();
            }
            continue;
        }

        let dictionary = VariantMetadata::try_new(metadata.value(row))?;
        let existing = if original.is_valid(row) {
            original.value(row)
        } else {
            EMPTY_OBJECT
        };
        directory.clear();
        let payload = merge_directory(existing, &dictionary, &additions, &mut directory)?;
        append_object(&mut output, &directory, payload, &additions, allocator)?;
    }
    Ok(Arc::new(output.finish()))
}

/// Size the directory and payload first so we can write the complete
/// object once, directly into the output array's backing buffer.
fn append_object(
    output: &mut ByteViewColumn<BinaryViewType>,
    directory: &[(u32, usize)],
    payload: &[u8],
    additions: &[(&str, Value<'_>)],
    allocator: &mut SlabAllocator,
) -> WriteResult<()> {
    let payload_size = payload.len()
        + additions
            .iter()
            .map(|(_, value)| value.len())
            .sum::<usize>();
    let id_width = width(
        directory
            .iter()
            .map(|&(id, _)| id)
            .max()
            .unwrap_or_default() as usize,
    );
    let offset_width = width(payload_size);
    let large = directory.len() > u8::MAX as usize;
    let count_width = if large { 4 } else { 1 };
    let length =
        1 + count_width + directory.len() * (id_width + offset_width) + offset_width + payload_size;
    if length > u32::MAX as usize {
        return Err(invalid(
            "variant object exceeds the maximum binary view size",
        ));
    }

    output.write_value(length, allocator, |bytes| {
        let mut bytes = bytes;
        let header = OBJECT
            | ((offset_width as u8 - 1) << OFFSET_SHIFT)
            | ((id_width as u8 - 1) << ID_SHIFT)
            | if large { LARGE_OBJECT } else { 0 };
        put(&mut bytes, &[header]);
        put(&mut bytes, &directory.len().to_le_bytes()[..count_width]);
        for (id, _) in directory {
            put(&mut bytes, &id.to_le_bytes()[..id_width]);
        }
        for (_, offset) in directory {
            put(&mut bytes, &offset.to_le_bytes()[..offset_width]);
        }
        put(&mut bytes, &payload_size.to_le_bytes()[..offset_width]);
        put(&mut bytes, payload);
        for (_, value) in additions {
            value.write(&mut bytes);
        }
        debug_assert!(bytes.is_empty());
    });
    Ok(())
}

impl ByteViewColumn<BinaryViewType> {
    /// Inline bytes travel with the view. For longer values retain just the
    /// referenced blocks, remapping each input block once for the fragment.
    fn reuse_view(
        &mut self,
        source: &BinaryViewArray,
        row: usize,
        source_blocks: &mut [Option<u32>],
    ) {
        let mut view = source.views()[row];
        if view as u32 > arrow_data::MAX_INLINE_VIEW_LEN {
            let original = arrow_data::ByteView::from(view);
            let index = original.buffer_index as usize;
            let block = source_blocks[index].get_or_insert_with(|| {
                self.seal_open_block();
                self.blocks.push(source.data_buffers()[index].clone());
                (self.blocks.len() - 1) as u32
            });
            view = original.with_buffer_index(*block).as_u128();
        }
        self.views.push(view);
        self.validity.append(true);
    }
}

/// Merge the two name-ordered sequences. Dictionary ids are local to each
/// row and need not be in name order. Existing offsets stay unchanged.
fn merge_directory<'a>(
    existing: &'a [u8],
    dictionary: &VariantMetadata<'_>,
    additions: &[(&str, Value<'_>)],
    directory: &mut Vec<(u32, usize)>,
) -> WriteResult<&'a [u8]> {
    let Some((&header, mut bytes)) = existing.split_first() else {
        return Err(invalid("empty variant fallback"));
    };
    if header & TWO_BITS != OBJECT {
        return Err(invalid("expected an object beside typed variant fields"));
    }
    let id_width = 1 + ((header >> ID_SHIFT) & TWO_BITS) as usize;
    let offset_width = 1 + ((header >> OFFSET_SHIFT) & TWO_BITS) as usize;
    let count_width = if header & LARGE_OBJECT == 0 { 1 } else { 4 };
    let count = unpack(take(&mut bytes, count_width)?) as usize;
    let ids = take(&mut bytes, count * id_width)?;
    let offsets = take(&mut bytes, count * offset_width)?;
    let size = unpack(take(&mut bytes, offset_width)?) as usize;
    if size != bytes.len() {
        return Err(invalid("invalid variant object payload size"));
    }

    let mut next_offset = size;
    let mut additions = additions.iter().peekable();
    for (id, offset) in ids
        .chunks_exact(id_width)
        .zip(offsets.chunks_exact(offset_width))
    {
        let id = unpack(id);
        let name = dictionary.name_bytes(id as usize)?;
        while let Some((new_name, value)) = additions.peek() {
            if new_name.as_bytes() == name {
                return Err(invalid(
                    "variant field appears in both typed_value and value",
                ));
            }
            if new_name.as_bytes() > name {
                break;
            }
            directory.push((field_id(dictionary, new_name)?, next_offset));
            next_offset += value.len();
            additions.next();
        }
        let offset = unpack(offset) as usize;
        if offset >= size {
            return Err(invalid("variant field offset outside payload"));
        }
        directory.push((id, offset));
    }
    for (name, value) in additions {
        directory.push((field_id(dictionary, name)?, next_offset));
        next_offset += value.len();
    }
    Ok(bytes)
}

fn field_id(dictionary: &VariantMetadata<'_>, name: &str) -> WriteResult<u32> {
    dictionary
        .get_entry(name)
        .map(|(id, _)| id)
        .ok_or_else(|| invalid("typed field missing from variant dictionary"))
}

fn take<'a>(bytes: &mut &'a [u8], length: usize) -> WriteResult<&'a [u8]> {
    bytes
        .split_off(..length)
        .ok_or_else(|| invalid("truncated variant object header"))
}

fn unpack(bytes: &[u8]) -> u32 {
    let mut number = [0; 4];
    number[..bytes.len()].copy_from_slice(bytes);
    u32::from_le_bytes(number)
}

fn width(value: usize) -> usize {
    (usize::BITS - value.leading_zeros()).div_ceil(8).max(1) as usize
}

fn put(output: &mut &mut [u8], bytes: &[u8]) {
    output
        .split_off_mut(..bytes.len())
        .unwrap()
        .copy_from_slice(bytes);
}

enum Value<'a> {
    Encoded(&'a [u8]),
    Number(u8, [u8; 8]),
    Text(&'a [u8]),
}

impl Value<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Encoded(bytes) => bytes.len(),
            Self::Number(_, bytes) => 1 + bytes.len(),
            Self::Text(bytes) => {
                bytes.len()
                    + if bytes.len() <= MAX_SHORT_STRING {
                        1
                    } else {
                        1 + size_of::<u32>()
                    }
            }
        }
    }

    fn write(&self, output: &mut &mut [u8]) {
        match self {
            Self::Encoded(bytes) => put(output, bytes),
            Self::Number(header, bytes) => {
                put(output, &[*header]);
                put(output, bytes);
            }
            Self::Text(bytes) => {
                if bytes.len() <= MAX_SHORT_STRING {
                    put(output, &[SHORT_STRING | ((bytes.len() as u8) << TYPE_BITS)]);
                } else {
                    put(output, &[STRING]);
                    put(output, &(bytes.len() as u32).to_le_bytes());
                }
                put(output, bytes);
            }
        }
    }
}
