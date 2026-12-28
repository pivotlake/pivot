//! What the bytes of a variant mean, in the binary encoding that Parquet has for variants.
//!
//! A variant is two pieces of bytes. The value is what it holds, and the metadata lists the names of
//! all fields in there. The fields refer to their names by positions in that list.
//!
//! The encoding demands that an object has its fields in the order of their names, and each name
//! once. Pivot relies on it when it looks for a field. The definitions take the first field with a
//! name, so they only say what pivot reads if a file follows that rule.

#[cfg(verus_only)]
use crate::pipeline::bytes::number_of;
#[cfg(verus_only)]
use crate::scan::page_encoding::after;
#[cfg(verus_only)]
use crate::sql::float::float_of_bits;
#[cfg(verus_only)]
use crate::sql::variant::VariantValue;
use vstd::prelude::*;

verus! {

/// The number in the `len` bytes from `start` on, or `None` if there are less bytes.
pub open spec fn number_at(bytes: Seq<u8>, start: nat, len: nat) -> Option<nat> {
    if start + len <= bytes.len() {
        Some(number_of(bytes.subrange(start as int, (start + len) as int)))
    } else {
        None
    }
}

/// The name at `id` in the metadata. After a byte that says how long the numbers are, it has the
/// number of names, where each name starts and the last one ends, and then the names.
pub open spec fn name_at(metadata: Seq<u8>, id: nat) -> Option<Seq<u8>> {
    if metadata.len() == 0 || metadata[0] % 16 != 1 {
        None
    } else {
        let number_len = metadata[0] as nat / 64 + 1;
        match number_at(metadata, 1, number_len) {
            Some(name_count) if id < name_count => {
                let start = number_at(metadata, 1 + number_len * (id + 1), number_len);
                let end = number_at(metadata, 1 + number_len * (id + 2), number_len);
                let names = after(metadata, 1 + number_len * (name_count + 2));
                match (start, end) {
                    (Some(start), Some(end)) if start <= end && end <= names.len() => Some(
                        names.subrange(start as int, end as int),
                    ),
                    _ => None,
                }
            },
            _ => None,
        }
    }
}

/// How an object or a list has its values. For an object, `count` numbers come first that are the
/// positions of the names in the metadata. The next numbers say where each value starts, and then
/// one says where the last value ends. The values follow.
pub struct ValuesLayout {
    pub count: nat,
    pub ids_start: nat,
    /// How many bytes the position of a name has. It is zero for a list.
    pub id_len: nat,
    /// How many bytes a number has that says where a value starts.
    pub offset_len: nat,
}

impl ValuesLayout {
    pub open spec fn offsets_start(self) -> nat {
        self.ids_start + self.count * self.id_len
    }

    pub open spec fn values_start(self) -> nat {
        self.offsets_start() + (self.count + 1) * self.offset_len
    }
}

/// How an object is stored, whose first byte has `info` in its upper six bits.
pub open spec fn object_layout(value: Seq<u8>, info: nat) -> Option<ValuesLayout> {
    let count_len = if info / 16 % 2 == 1 {
        4nat
    } else {
        1
    };
    match number_at(value, 1, count_len) {
        Some(count) => Some(
            ValuesLayout {
                count,
                ids_start: 1 + count_len,
                id_len: info / 4 % 4 + 1,
                offset_len: info % 4 + 1,
            },
        ),
        None => None,
    }
}

pub open spec fn list_layout(value: Seq<u8>, info: nat) -> Option<ValuesLayout> {
    let count_len = if info / 4 % 2 == 1 {
        4nat
    } else {
        1
    };
    match number_at(value, 1, count_len) {
        Some(count) => Some(
            ValuesLayout { count, ids_start: 1 + count_len, id_len: 0, offset_len: info % 4 + 1 },
        ),
        None => None,
    }
}

/// The name of field `i` of an object.
pub open spec fn field_name(
    metadata: Seq<u8>,
    value: Seq<u8>,
    layout: ValuesLayout,
    i: nat,
) -> Option<Seq<u8>> {
    match number_at(value, layout.ids_start + i * layout.id_len, layout.id_len) {
        Some(id) => name_at(metadata, id),
        None => None,
    }
}

/// The first field with `name`, from the one at `i` on.
pub open spec fn find_field(
    metadata: Seq<u8>,
    value: Seq<u8>,
    layout: ValuesLayout,
    name: Seq<u8>,
    i: nat,
) -> Option<nat>
    decreases layout.count - i,
{
    if i >= layout.count {
        None
    } else if field_name(metadata, value, layout, i) == Some(name) {
        Some(i)
    } else {
        find_field(metadata, value, layout, name, i + 1)
    }
}

/// The bytes from the value at `i` of an object or a list on. How many of them it has is said by
/// its first bytes.
pub open spec fn value_at(value: Seq<u8>, layout: ValuesLayout, i: nat) -> Seq<u8> {
    match number_at(value, layout.offsets_start() + i * layout.offset_len, layout.offset_len) {
        Some(offset) => after(value, layout.values_start() + offset),
        None => Seq::empty(),
    }
}

/// `number` is the one in the `byte_count` bytes of an integer that can be negative.
pub open spec fn signed_integer(number: nat, byte_count: u8) -> VariantValue {
    let number = match byte_count {
        1 => number as u8 as i8 as int,
        2 => number as u16 as i16 as int,
        4 => number as u32 as i32 as int,
        _ => number as u64 as i64 as int,
    };
    VariantValue::Integer { number, byte_count }
}

/// How many bytes a value has whose type is not described further.
pub open spec fn len_of_other(type_id: u8, bytes: Seq<u8>) -> Option<nat> {
    match type_id {
        // Decimals, with one byte for the scale.
        8 => Some(5),
        9 => Some(9),
        10 => Some(17),
        // A date, and a float of 32 bits.
        11 | 14 => Some(4),
        // Points in time, and the time of a day.
        12 | 13 | 17 | 18 | 19 => Some(8),
        // Binary data, after its length.
        15 => match number_at(bytes, 0, 4) {
            Some(len) => Some(4 + len),
            None => None,
        },
        // A UUID.
        20 => Some(16),
        _ => None,
    }
}

/// The value of the type with the number `type_id` that `bytes` start with.
pub open spec fn scalar_of(type_id: u8, bytes: Seq<u8>) -> Option<VariantValue> {
    match type_id {
        0 => Some(VariantValue::Null),
        1 => Some(VariantValue::Boolean(true)),
        2 => Some(VariantValue::Boolean(false)),
        3 | 4 | 5 | 6 => {
            let byte_count = match type_id {
                3 => 1u8,
                4 => 2,
                5 => 4,
                _ => 8,
            };
            match number_at(bytes, 0, byte_count as nat) {
                Some(number) => Some(signed_integer(number, byte_count)),
                None => None,
            }
        },
        7 => match number_at(bytes, 0, 8) {
            Some(bits) => Some(VariantValue::Double(float_of_bits(bits as u64))),
            None => None,
        },
        16 => match number_at(bytes, 0, 4) {
            Some(len) if 4 + len <= bytes.len() => Some(
                VariantValue::Text(bytes.subrange(4, (4 + len) as int)),
            ),
            _ => None,
        },
        _ => match len_of_other(type_id, bytes) {
            Some(len) if len <= bytes.len() => Some(
                VariantValue::Other { type_id, bytes: bytes.take(len as int) },
            ),
            _ => None,
        },
    }
}

/// What a variant with these bytes holds. More bytes can follow the value. Its first byte has the
/// kind of the value in the lower two bits.
pub open spec fn variant_of(metadata: Seq<u8>, value: Seq<u8>) -> VariantValue
    decreases value.len(),
{
    let unknown = VariantValue::Unknown { metadata, value };
    if value.len() == 0 {
        unknown
    } else {
        let info = value[0] as nat / 4;
        let kind = value[0] % 4;
        if kind == 0 {
            match scalar_of(value[0] / 4, value.skip(1)) {
                Some(scalar) => scalar,
                None => unknown,
            }
        } else if kind == 1 {
            // A short text, whose length is in the first byte.
            if 1 + info <= value.len() {
                VariantValue::Text(value.subrange(1, (1 + info) as int))
            } else {
                unknown
            }
        } else if kind == 2 {
            match object_layout(value, info) {
                Some(layout) => VariantValue::Object(
                    IMap::new(
                        |name: Seq<u8>| find_field(metadata, value, layout, name, 0) is Some,
                        |name: Seq<u8>|
                            {
                                let i = find_field(metadata, value, layout, name, 0)->0;
                                let field = value_at(value, layout, i);
                                if field.len() < value.len() {
                                    variant_of(metadata, field)
                                } else {
                                    unknown
                                }
                            },
                    ),
                ),
                None => unknown,
            }
        } else {
            match list_layout(value, info) {
                Some(layout) => VariantValue::List(
                    Seq::new(
                        layout.count,
                        |i: int|
                            {
                                let element = value_at(value, layout, i as nat);
                                if element.len() < value.len() {
                                    variant_of(metadata, element)
                                } else {
                                    unknown
                                }
                            },
                    ),
                ),
                None => unknown,
            }
        }
    }
}

} // verus!
