//! Reads variants in Parquet's binary encoding.

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
use crate::pipeline::bytes::{are_same_bytes, read_u64};
use crate::pipeline::operator::create_error;
use crate::scan::decoding::varints::skip_bytes;
#[cfg(verus_only)]
use crate::scan::page_encoding::after;
#[cfg(verus_only)]
use crate::scan::stored_variants::names_in_path;
#[cfg(verus_only)]
use crate::scan::variant_encoding::{
    ValuesLayout, field_name, find_field, len_of_other, list_layout, name_at, number_at,
    object_layout, scalar_of, value_at, variant_of,
};
#[cfg(verus_only)]
use crate::sql::variant::{VariantValue, field_of, part_at_path};
use dispatch::UnaryError;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// The number in the `len` bytes from `start` on, or `None` if there are less bytes.
#[inline(always)]
pub fn read_number(bytes: &[u8], start: usize, len: usize) -> (number: Option<u32>)
    requires
        1 <= len <= 4,
    ensures
        match number {
            Some(number) => {
                &&& number_at(bytes@, start as nat, len as nat) == Some(number as nat)
                &&& start + len <= bytes.len()
                &&& len == 1 ==> number < 0x100
            },
            None => number_at(bytes@, start as nat, len as nat) is None,
        },
{
    if start > bytes.len() || len > bytes.len() - start {
        return None;
    }
    let mut number: u32 = 0;
    let mut i = len;
    proof {
        assert(bytes@.subrange((start + len) as int, (start + len) as int) =~= Seq::empty());
    }
    while i > 0
        invariant
            i <= len <= 4,
            start + len <= bytes.len(),
            number == number_of(bytes@.subrange(start + i, start + len)),
            i == len ==> number == 0,
            i + 1 == len ==> number < 0x100,
            i + 2 == len ==> number < 0x1_0000,
            i + 3 == len ==> number < 0x100_0000,
        decreases i,
    {
        let ghost later = bytes@.subrange(start + i, start + len);
        i -= 1;
        number = number * 0x100 + bytes[start + i] as u32;
        proof {
            assert(bytes@.subrange(start + i, start + len).drop_first() =~= later);
        }
    }
    Some(number)
}

/// The name at `id` in the metadata of a variant.
pub fn read_name(metadata: &[u8], id: u32) -> (name: Option<&[u8]>)
    ensures
        match name {
            Some(name) => name_at(metadata@, id as nat) == Some(name@),
            None => name_at(metadata@, id as nat) is None,
        },
{
    if metadata.is_empty() || metadata[0] % 16 != 1 {
        return None;
    }
    let number_len = (metadata[0] / 64 + 1) as usize;
    let name_count = read_number(metadata, 1, number_len)?;
    if id >= name_count {
        return None;
    }
    proof {
        let count = name_count as nat;
        assert(number_len * (id + 2) <= 4 * 0x1_0000_0001 && number_len * (count + 2) <= 4
            * 0x1_0000_0001 && number_len * (id + 1) + number_len == number_len * (id + 2))
            by (nonlinear_arith)
            requires
                number_len <= 4,
                id < count <= u32::MAX,
        ;
    }
    let start_of_offset = 1 + number_len * (id as usize + 1);
    let start = read_number(metadata, start_of_offset, number_len)? as usize;
    let end = read_number(metadata, start_of_offset + number_len, number_len)? as usize;
    let names_start = 1 + number_len * (name_count as usize + 2);
    if start > end || names_start > metadata.len() || end > metadata.len() - names_start {
        proof {
            assert(names_start > metadata.len() && end == 0 ==> start > end || start == end);
        }
        if start == 0 && end == 0 {
            return Some(slice_subrange(metadata, 0, 0));
        }
        return None;
    }
    let name = slice_subrange(metadata, names_start + start, names_start + end);
    proof {
        let names = after(metadata@, names_start as nat);
        assert(name@ =~= names.subrange(start as int, end as int));
    }
    Some(name)
}

/// How an object has its fields, see `ValuesLayout`.
#[derive(Clone, Copy)]
pub struct ObjectLayout {
    pub count: u32,
    pub ids_start: usize,
    pub id_len: usize,
    pub offset_len: usize,
}

impl ObjectLayout {
    pub open spec fn layout(self) -> ValuesLayout {
        ValuesLayout {
            count: self.count as nat,
            ids_start: self.ids_start as nat,
            id_len: self.id_len as nat,
            offset_len: self.offset_len as nat,
        }
    }

    pub open spec fn is_valid(self) -> bool {
        &&& self.ids_start <= 5
        &&& 1 <= self.id_len <= 4
        &&& 1 <= self.offset_len <= 4
    }
}

/// A variant, of which only the first bytes were read.
#[derive(Clone, Copy)]
pub enum ReadVariant<'a> {
    Null,
    Boolean(bool),
    /// An integer, and in how many bytes it is.
    Integer(i64, u8),
    Double(f64),
    /// Text, as its UTF-8 bytes.
    Text(&'a [u8]),
    Object(ObjectLayout),
    List,
    /// A value of another type, which has this number, and its bytes.
    Other(u8, &'a [u8]),
}

impl ReadVariant<'_> {
    /// Whether this is what a variant with the bytes `value` holds.
    pub open spec fn is_read_from(self, value: Seq<u8>) -> bool {
        match self {
            ReadVariant::Object(object) => {
                &&& value.len() > 0
                &&& value[0] % 4 == 2
                &&& object_layout(value, value[0] as nat / 4) == Some(object.layout())
                &&& object.is_valid()
            },
            ReadVariant::List => forall|metadata: Seq<u8>| #[trigger]
                variant_of(metadata, value) is List,
            _ => forall|metadata: Seq<u8>| #[trigger]
                variant_of(metadata, value) == self.scalar(),
        }
    }

    /// What it holds, if it is neither an object nor a list.
    pub open spec fn scalar(self) -> VariantValue {
        match self {
            ReadVariant::Null => VariantValue::Null,
            ReadVariant::Boolean(value) => VariantValue::Boolean(value),
            ReadVariant::Integer(number, byte_count) => VariantValue::Integer {
                number: number as int,
                byte_count,
            },
            ReadVariant::Double(value) => VariantValue::Double(value),
            ReadVariant::Text(text) => VariantValue::Text(text@),
            ReadVariant::Other(type_id, bytes) => VariantValue::Other {
                type_id,
                bytes: bytes@,
            },
            ReadVariant::Object(_) | ReadVariant::List => arbitrary(),
        }
    }
}

/// Reads what a variant with the bytes `value` holds. `None` if `variant_encoding` does not
/// describe it.
#[inline]
pub fn read_variant(value: &[u8]) -> (variant: Option<ReadVariant<'_>>)
    ensures
        variant matches Some(variant) ==> variant.is_read_from(value@),
{
    if value.is_empty() {
        return None;
    }
    let info = value[0] / 4;
    match value[0] % 4 {
        0 => read_scalar(info, value),
        1 => {
            let end = 1 + info as usize;
            if end > value.len() {
                return None;
            }
            Some(ReadVariant::Text(slice_subrange(value, 1, end)))
        },
        2 => {
            let count_len = if info / 16 % 2 == 1 {
                4
            } else {
                1
            };
            let count = read_number(value, 1, count_len)?;
            Some(
                ReadVariant::Object(
                    ObjectLayout {
                        count,
                        ids_start: 1 + count_len,
                        id_len: (info / 4 % 4 + 1) as usize,
                        offset_len: (info % 4 + 1) as usize,
                    },
                ),
            )
        },
        _ => {
            let count_len = if info / 4 % 2 == 1 {
                4
            } else {
                1
            };
            read_number(value, 1, count_len)?;
            Some(ReadVariant::List)
        },
    }
}

/// Reads the value of the type with the number `type_id`, which follows the first byte of `value`.
#[inline]
fn read_scalar(type_id: u8, value: &[u8]) -> (scalar: Option<ReadVariant<'_>>)
    requires
        value.len() > 0,
        value[0] % 4 == 0,
        type_id == value[0] / 4,
    ensures
        scalar matches Some(scalar) ==> scalar.is_read_from(value@),
{
    let bytes = skip_bytes(value, 1);
    proof {
        assert(bytes@ =~= value@.skip(1));
    }
    match type_id {
        0 => Some(ReadVariant::Null),
        1 => Some(ReadVariant::Boolean(true)),
        2 => Some(ReadVariant::Boolean(false)),
        3 => Some(ReadVariant::Integer(read_number(bytes, 0, 1)? as u8 as i8 as i64, 1)),
        4 => Some(ReadVariant::Integer(read_number(bytes, 0, 2)? as u16 as i16 as i64, 2)),
        5 => Some(ReadVariant::Integer(read_number(bytes, 0, 4)? as i32 as i64, 4)),
        6 | 7 => {
            if bytes.len() < 8 {
                return None;
            }
            let bits = read_u64(bytes, 0);
            if type_id == 6 {
                Some(ReadVariant::Integer(bits as i64, 8))
            } else {
                Some(ReadVariant::Double(f64::from_bits(bits)))
            }
        },
        16 => {
            let len = read_number(bytes, 0, 4)? as usize;
            if len > bytes.len() - 4 {
                return None;
            }
            Some(ReadVariant::Text(slice_subrange(bytes, 4, 4 + len)))
        },
        _ => {
            let len = match type_id {
                8 => 5,
                9 => 9,
                10 => 17,
                11 | 14 => 4,
                12 | 13 | 17 | 18 | 19 => 8,
                15 => 4 + read_number(bytes, 0, 4)? as usize,
                20 => 16,
                _ => return None,
            };
            if len > bytes.len() {
                return None;
            }
            let other = slice_subrange(bytes, 0, len);
            proof {
                assert(other@ =~= bytes@.take(len as int));
            }
            Some(ReadVariant::Other(type_id, other))
        },
    }
}

/// Finds the value of the field `name` of a variant, or `None` if it has no such field. Fails if
/// `variant_encoding` does not describe the bytes.
pub fn find_field_value<'a>(metadata: &[u8], value: &'a [u8], name: &[u8]) -> (result: Result<
    Option<&'a [u8]>,
    UnaryError,
>)
    ensures
        result matches Ok(found) ==> match found {
            Some(field) => field_of(variant_of(metadata@, value@), name@) == Some(
                variant_of(metadata@, field@),
            ),
            None => field_of(variant_of(metadata@, value@), name@) is None,
        },
{
    let Some(variant) = read_variant(value) else {
        return Err(create_error("a variant cannot be read"));
    };
    let ReadVariant::Object(object) = variant else {
        proof {
            let variant = variant_of(metadata@, value@);
            assert(!(variant is Object) && !(variant is Unknown));
        }
        return Ok(None);
    };
    let ghost layout = object.layout();
    let count = object.count as usize;
    let ObjectLayout { ids_start, id_len, offset_len, .. } = object;
    for i in 0..count
        invariant
            count == object.count,
            layout == object.layout(),
            object == (ObjectLayout { count: object.count, ids_start, id_len, offset_len }),
            object.is_valid(),
            value.len() > 0,
            value[0] % 4 == 2,
            object_layout(value@, value[0] as nat / 4) == Some(layout),
            find_field(metadata@, value@, layout, name@, 0) == find_field(
                metadata@,
                value@,
                layout,
                name@,
                i as nat,
            ),
    {
        proof {
            values_are_close(count as int, i as int, id_len as int, offset_len as int);
        }
        let Some(id) = read_number(value, ids_start + i * id_len, id_len) else {
            return Err(create_error("an object of a variant ends too early"));
        };
        let Some(candidate) = read_name(metadata, id) else {
            return Err(create_error("a field of a variant has no name"));
        };
        if candidate.len() == name.len() && are_same_bytes(candidate, name) {
            let offsets_start = ids_start + count * id_len;
            let Some(offset) = read_number(value, offsets_start + i * offset_len, offset_len) else {
                return Err(create_error("an object of a variant ends too early"));
            };
            let start = offsets_start + (count + 1) * offset_len + offset as usize;
            if start > value.len() {
                return Err(create_error("an object of a variant ends too early"));
            }
            return Ok(Some(skip_bytes(value, start)));
        }
    }
    Ok(None)
}

/// The numbers of an object are not so far away that their places do not fit into a `usize`.
proof fn values_are_close(count: int, i: int, id_len: int, offset_len: int)
    requires
        0 <= i < count <= u32::MAX,
        1 <= id_len <= 4,
        1 <= offset_len <= 4,
    ensures
        0 <= i * id_len <= 4 * u32::MAX,
        0 <= count * id_len <= 4 * u32::MAX,
        0 <= i * offset_len <= 4 * u32::MAX,
        0 <= (count + 1) * offset_len <= 4 * (u32::MAX + 1),
{
    assert(0 <= i * id_len <= 4 * u32::MAX && 0 <= count * id_len <= 4 * u32::MAX && 0 <= i
        * offset_len <= 4 * u32::MAX && 0 <= (count + 1) * offset_len <= 4 * (u32::MAX + 1))
        by (nonlinear_arith)
        requires
            0 <= i < count <= u32::MAX,
            1 <= id_len <= 4,
            1 <= offset_len <= 4,
    ;
}

/// Finds what a variant has at the names of `path` from the one at `start` on, or `None` if it has
/// nothing there. Fails if `variant_encoding` does not describe the bytes.
pub fn find_part<'a>(metadata: &[u8], value: &'a [u8], path: &[String], start: usize) -> (result:
    Result<Option<&'a [u8]>, UnaryError>)
    requires
        start <= path.len(),
    ensures
        result matches Ok(found) ==> {
            let names = names_in_path(path@).skip(start as int);
            match found {
                Some(part) => part_at_path(variant_of(metadata@, value@), names) == Some(
                    variant_of(metadata@, part@),
                ),
                None => part_at_path(variant_of(metadata@, value@), names) is None,
            }
        },
{
    let ghost names = names_in_path(path@);
    let mut part = value;
    for i in start..path.len()
        invariant
            start <= path.len(),
            names == names_in_path(path@),
            part_at_path(variant_of(metadata@, value@), names.skip(start as int)) == part_at_path(
                variant_of(metadata@, part@),
                names.skip(i as int),
            ),
    {
        proof {
            assert(names.skip(i as int).skip(1) =~= names.skip(i + 1));
            assert(names.skip(i as int)[0] == path[i as int]@);
        }
        let name = path[i].as_str();
        let Some(field) = find_field_value(metadata, part, name.as_bytes())? else {
            return Ok(None);
        };
        part = field;
    }
    Ok(Some(part))
}

} // verus!
